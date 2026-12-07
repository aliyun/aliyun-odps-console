"""Run the command suite in Aone CI without a Docker daemon."""

from __future__ import annotations

import argparse
import hashlib
import json
import shutil
import socket
import subprocess
import sys
import tarfile
import tempfile
import time
import urllib.request
from pathlib import Path

from .services import EMULATOR
from .upgrade import download, isolated_env, require, sha256

IMAGE_ARCHIVE = "maxcompute-emulator-1.2.0-linux-amd64.tar.gz"
IMAGE_URL = "https://github.com/dingxin-tech/maxcompute-emulator/releases/download/v1.2.0/" + IMAGE_ARCHIVE
IMAGE_SHA256 = "a05bc09ac6ac78693c85e5c39f813edf72e6fee08a74b00ee3d27b0b35389629"
LIB = "usr/lib/x86_64-linux-gnu"

# Run the emulator with the loader and libraries from the pinned image.
# The Aone Linux runner has its own system libc and provides no Docker socket.
IMAGE_FILES = {
    "usr/local/bin/emulator": "emulator",
    "opt/emulator/seed.sql": "seed.sql",
    f"{LIB}/ld-linux-x86-64.so.2": "ld-linux-x86-64.so.2",
    f"{LIB}/libc.so.6": "libc.so.6",
    f"{LIB}/libm.so.6": "libm.so.6",
    f"{LIB}/libgcc_s.so.1": "libgcc_s.so.1",
    f"{LIB}/libstdc++.so.6.0.30": "libstdc++.so.6",
}


def unpack_layer(layer_file, root, pending):
    with tarfile.open(fileobj=layer_file, mode="r|*") as contents:
        for member in contents:
            name = member.name.removeprefix("./")
            if member.isfile() and name in pending:
                path = root / pending.pop(name)
                with contents.extractfile(member) as stream, path.open("wb") as output:
                    shutil.copyfileobj(stream, output)
                path.chmod(member.mode & 0o755)


def unpack_image(archive, root):
    require(sha256(archive) == IMAGE_SHA256, "Emulator image archive checksum does not match")
    pending = IMAGE_FILES.copy()
    with tarfile.open(archive, mode="r:gz") as image:
        with image.extractfile("manifest.json") as manifest_file:
            manifest, = json.load(manifest_file)
        for layer in reversed(manifest["Layers"]):
            with image.extractfile(layer) as layer_file:
                unpack_layer(layer_file, root, pending)
            if not pending:
                break
    require(not pending, f"Missing files from the emulator image: {sorted(pending)}")


def unpack_registry_image(root):
    tagged_repository, digest = EMULATOR.split("@")
    repository = tagged_repository.rsplit(":", 1)[0]
    auth = f"https://auth.docker.io/token?service=registry.docker.io&scope=repository:{repository}:pull"
    with urllib.request.urlopen(auth, timeout=20) as response:
        token = json.load(response)["token"]
    registry = f"https://registry-1.docker.io/v2/{repository}"

    def request(path, accept="application/octet-stream"):
        item = urllib.request.Request(f"{registry}/{path}", headers={"Accept": accept})
        item.add_unredirected_header("Authorization", "Bearer " + token)
        return item

    accept = "application/vnd.oci.image.manifest.v1+json, application/vnd.docker.distribution.manifest.v2+json"
    with urllib.request.urlopen(request(f"manifests/{digest}", accept), timeout=20) as response:
        manifest = response.read()
    require("sha256:" + hashlib.sha256(manifest).hexdigest() == digest, "Emulator manifest digest does not match")
    pending = IMAGE_FILES.copy()
    archive = root / "layer.tar"
    for layer in reversed(json.loads(manifest)["layers"]):
        digest = layer["digest"]
        download(request(f"blobs/{digest}"), archive)
        require("sha256:" + sha256(archive) == digest, "Emulator layer digest does not match")
        with archive.open("rb") as layer_file:
            unpack_layer(layer_file, root, pending)
        if not pending:
            break
    archive.unlink()
    require(not pending, f"Missing files from the emulator image: {sorted(pending)}")


def command_suite(root, candidate, version):
    with socket.socket() as port:
        port.bind(("127.0.0.1", 0))
        address = f"127.0.0.1:{port.getsockname()[1]}"
    endpoint = f"http://{address}"
    env = isolated_env(root)
    process = subprocess.Popen([
        str(root / "ld-linux-x86-64.so.2"), "--library-path", str(root),
        str(root / "emulator"), "--listen", address, "--seed", str(root / "seed.sql"),
    ], cwd=root, env=env)
    try:
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        for _ in range(40):
            require(process.poll() is None, f"Emulator process exited with code {process.returncode}")
            try:
                with opener.open(endpoint + "/readyz", timeout=2) as response:
                    if json.load(response)["status"] == "ready":
                        break
            except OSError:
                time.sleep(1)
        else:
            raise RuntimeError("The emulator did not become ready")

        driver = Path(__file__).resolve().parents[1] / "regression_test.py"
        return subprocess.run([
            sys.executable, str(driver), "--maxc", str(candidate),
            "--emulator", endpoint, "--expected-version", version,
        ], env=env, check=False).returncode
    finally:
        if process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=15)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--maxc", type=Path, required=True)
    parser.add_argument("--expected-version", required=True)
    parser.add_argument("--image-archive", type=Path, help="Use a cached copy of the pinned emulator archive")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="maxc-emulator-") as directory:
        root = Path(directory)
        if args.image_archive is not None:
            unpack_image(args.image_archive, root)
        else:
            try:
                unpack_registry_image(root)
            except (OSError, RuntimeError) as exc:
                print(f"Emulator registry download failed ({type(exc).__name__}), using the release archive", file=sys.stderr)
                archive = root / IMAGE_ARCHIVE
                download(IMAGE_URL, archive)
                unpack_image(archive, root)
        return command_suite(root, args.maxc.resolve(), args.expected_version)


if __name__ == "__main__":
    sys.exit(main())
