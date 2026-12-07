import hashlib
from pathlib import Path
from zipfile import ZipFile

import pytest

from scripts.bench_wheel import read_release, wheel_pin

VERSION = "0.9.11.dev4"
SOURCE_SHA = "a" * 40
WHEEL = f"maxc_cli-{VERSION}-py3-none-any.whl"


def make_wheel(directory: Path, version: str = VERSION) -> Path:
    target = directory / WHEEL
    with ZipFile(target, "w") as package:
        package.writestr(
            f"maxc_cli-{VERSION}.dist-info/METADATA",
            f"Metadata-Version: 2.1\nName: maxc-cli\nVersion: {version}\n",
        )
    return target


def test_bench_wheel_pin_binds_exact_bytes_and_source(tmp_path):
    wheel = make_wheel(tmp_path)
    release = read_release(wheel, SOURCE_SHA)
    assert release == {
        "sourceSha": SOURCE_SHA,
        "filename": WHEEL,
        "version": VERSION,
        "bytes": wheel.stat().st_size,
        "sha256": hashlib.sha256(wheel.read_bytes()).hexdigest(),
    }
    url = f"https://releases.example.com/maxc/{release['sha256']}/{WHEEL}"
    assert wheel_pin(release, url) == f"{release['sha256']} {release['bytes']} {url}"


def test_read_release_rejects_mismatched_metadata_and_source(tmp_path):
    wheel = make_wheel(tmp_path, "0.9.10")
    with pytest.raises(ValueError, match="metadata disagrees"):
        read_release(wheel, SOURCE_SHA)
    with pytest.raises(ValueError, match="full Git commit SHA"):
        read_release(wheel, "main")


@pytest.mark.parametrize("url", [
    f"http://releases.example.com/{WHEEL}",
    f"https://user@releases.example.com/{WHEEL}",
    f"https://releases.example.com/{WHEEL}?temporary_signature=value",
    f"https://releases.example.com/{WHEEL}?",
    f"https://releases.example.com/{WHEEL}#",
    f"https://releases.example.com/../{WHEEL}",
    "https://releases.example.com/other.whl",
])
def test_pin_requires_an_exact_downloadable_wheel_path(tmp_path, url):
    release = read_release(make_wheel(tmp_path), SOURCE_SHA)
    with pytest.raises(ValueError, match="HTTPS download URL"):
        wheel_pin(release, url)
