"""Resolve paths and validate or publish transfer files."""

from __future__ import annotations

import errno
import os
import shutil
import tempfile
from pathlib import Path

from ..exceptions import ValidationError


def resolve_path(raw_path: str | None, *, base_dir: Path) -> Path:
    if not raw_path:
        raise ValidationError("Configuration path cannot be empty.")
    path = Path(raw_path).expanduser()
    if not path.is_absolute():
        path = (base_dir / path).resolve()
    return path


def validate_upload_input_path(file_path: str | Path) -> Path:
    """Fail locally for missing, non-regular, or unreadable upload input."""
    path = Path(file_path).expanduser().absolute()
    if not path.exists():
        raise ValidationError(
            f"Upload input does not exist: {path}",
            suggestion="Choose an existing readable CSV/TSV file.",
        )
    if not path.is_file():
        raise ValidationError(
            f"Upload input is not a regular file: {path}",
            suggestion="Choose a regular CSV/TSV file.",
        )
    try:
        with path.open("rb") as stream:
            stream.read(0)
    except OSError as exc:
        raise ValidationError(
            f"Upload input is not readable: {path}: {exc}",
            suggestion="Check the file permissions and try again.",
        ) from exc
    return path


def publish_new_output(staged: Path, output: Path) -> None:
    """Publish a staged file without overwriting a concurrent destination."""
    try:
        os.link(staged, output)
        return
    except OSError as exc:
        if exc.errno not in {errno.ENOTSUP, errno.EOPNOTSUPP, errno.ENOSYS}:
            raise

    # OSSFS supports exclusive creation but does not support hard links.
    # Keep the no-overwrite guarantee when publishing to a mounted workspace.
    created = None
    try:
        with staged.open("rb") as data, os.fdopen(
            os.open(output, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb"
        ) as handle:
            created = os.fstat(handle.fileno())
            shutil.copyfileobj(data, handle)
            handle.flush()
            os.fsync(handle.fileno())
    except BaseException:
        if created is not None:
            try:
                if os.path.samestat(created, output.lstat()):
                    output.unlink()
            except FileNotFoundError:
                pass
        raise


def validate_download_output_path(
    output_path: str | Path,
    *,
    overwrite: bool,
) -> Path:
    """Fail locally before a download session for an unusable destination."""
    path = Path(output_path).expanduser().absolute()
    if path.exists():
        if path.is_dir():
            raise ValidationError(f"Download output is a directory: {path}")
        if not overwrite:
            raise ValidationError(
                f"Download output already exists: {path}",
                suggestion="Choose a new path or pass --overwrite to replace the file.",
            )
    parent = path.parent
    if not parent.exists():
        raise ValidationError(
            f"Download output directory does not exist: {parent}",
            suggestion="Create the directory or choose an existing writable directory.",
        )
    if not parent.is_dir():
        raise ValidationError(f"Download output parent is not a directory: {parent}")
    if not os.access(parent, os.W_OK):
        raise ValidationError(
            f"Download output directory is not writable: {parent}",
            suggestion="Choose a writable directory or correct its permissions.",
        )
    return path


def publish_script(filename: str, script: str) -> Path:
    """Publish UTF-8 script bytes with exclusive creation and private permissions."""
    path = Path(filename).expanduser()
    try:
        with tempfile.TemporaryDirectory(dir=path.parent) as tmp:
            staged = Path(tmp) / "script"
            with os.fdopen(
                os.open(staged, os.O_CREAT | os.O_WRONLY | os.O_EXCL, 0o600), "wb"
            ) as out:
                out.write(script.encode("utf-8"))
            publish_new_output(staged, path)
    except FileExistsError:
        raise ValidationError("Script destination already exists. Choose a new path.") from None
    except OSError:
        raise ValidationError(
            "Cannot save script. Check the destination directory and permissions."
        ) from None
    return path
