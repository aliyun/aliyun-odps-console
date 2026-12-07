"""Execution limits enabled by the platform for an agent's managed Bash turn."""

import json
import os
from contextlib import contextmanager
from pathlib import Path
from uuid import uuid4

from ..exceptions import MaxCError, PermissionDeniedError
from ..state.permissions import (
    close_private_directory,
    fsync_private_directory,
    open_private_directory,
    open_private_file_at,
    replace_private_file_at,
    unlink_private_file_at,
)

MANAGED_SHELL_STATE = "MAXC_MANAGED_SHELL_STATE"
_NATIVE_DIAGNOSIS_RECEIPT = "native-job-diagnosis.json"


class ManagedDiagnosisAttemptedError(MaxCError):
    error_code = "MANAGED_DIAGNOSIS_ATTEMPTED"
    recoverable = False


def require_native_sql() -> None:
    if MANAGED_SHELL_STATE in os.environ:
        raise PermissionDeniedError(
            "Managed Bash cannot submit SQL. Use the authorized SQL tool for a requested submission.",
            recoverable=False,
        )


@contextmanager
def _managed_state_directory():
    state = os.environ.get(MANAGED_SHELL_STATE)
    if state is None:
        yield None
        return
    if not state or not Path(state).is_absolute():
        raise PermissionDeniedError("Managed Bash diagnosis state is unavailable.", recoverable=False)
    directory = open_private_directory(Path(state), create=False, secure_existing=True)
    try:
        yield directory
    finally:
        close_private_directory(directory)


def claim_diagnosis_attempt() -> bool:
    """Retain the first attempt across child exit, timeout, and concurrent calls."""
    try:
        with _managed_state_directory() as directory:
            if directory is None:
                return False
            attempt = open_private_file_at(directory, "job-diagnose.attempt", os.O_WRONLY | os.O_EXCL, create=True)
            os.close(attempt)
    except FileExistsError:
        raise ManagedDiagnosisAttemptedError(
            "This turn already attempted job diagnosis. Return the available receipt and any evidence gaps."
        ) from None
    except OSError:
        raise PermissionDeniedError("Managed Bash diagnosis state is unavailable.", recoverable=False) from None
    return True


def load_native_diagnosis_receipt():
    try:
        with _managed_state_directory() as directory:
            if directory is None:
                return None
            try:
                descriptor = open_private_file_at(directory, _NATIVE_DIAGNOSIS_RECEIPT, os.O_RDONLY)
            except FileNotFoundError:
                return None
            with os.fdopen(descriptor, "rb") as handle:
                content = handle.read(4097)
            if len(content) > 4096:
                raise ValueError("Diagnostic receipt exceeds its size limit.")
            return json.loads(content)
    except (OSError, ValueError, RecursionError):
        raise PermissionDeniedError("Managed Bash diagnosis state is unavailable.", recoverable=False) from None


def save_native_diagnosis_receipt(receipt):
    with _managed_state_directory() as directory:
        if directory is None:
            return
        temporary = f".{_NATIVE_DIAGNOSIS_RECEIPT}.{uuid4().hex}"
        descriptor = open_private_file_at(directory, temporary, os.O_WRONLY | os.O_EXCL, create=True)
        try:
            with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
                json.dump(receipt, handle)
                handle.flush()
                os.fsync(handle.fileno())
            replace_private_file_at(directory, temporary, _NATIVE_DIAGNOSIS_RECEIPT)
            fsync_private_directory(directory)
        finally:
            try:
                unlink_private_file_at(directory, temporary)
            except FileNotFoundError:
                pass
