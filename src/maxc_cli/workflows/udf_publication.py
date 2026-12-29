"""Create one digest-bound function/resource pair. Never execute the supplied code."""

from __future__ import annotations

import hashlib
import os
import re
import stat
from pathlib import Path

from ..exceptions import MaxCError, ValidationError
from ..models import Envelope
from ..state.permissions import _is_link_or_reparse

_MAX_SIZE = 16 * 1024 * 1024
_IDENTIFIER = r"[A-Za-z_][A-Za-z0-9_]{0,127}"
_PLAN = {"absent": "would_create", "uploaded": "would_register", "registered": "already_registered"}


def _failure(code, message, **context):
    error = MaxCError(message, recoverable=False, context=context)
    error.error_code = code
    return error


def _snapshot(path: Path) -> bytes:
    """Read one bounded regular file and upload these same bytes, never reopen the path."""
    try:
        before = path.lstat()
        if (_is_link_or_reparse(before) or not stat.S_ISREG(before.st_mode)
                or before.st_nlink != 1 or not 0 < before.st_size <= _MAX_SIZE):
            raise ValidationError("Expected a non-empty regular file up to 16 MiB without links.")
        flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
        with os.fdopen(os.open(path, flags | getattr(os, "O_BINARY", 0)), "rb") as source:
            if not os.path.samestat(before, os.fstat(source.fileno())):
                raise ValidationError("The source was replaced while opening it.")
            content = source.read(_MAX_SIZE + 1)
        if len(content) != before.st_size:
            raise ValidationError("The source size changed while reading it.")
        return content
    except OSError:
        raise ValidationError("Cannot open the local UDF source file.") from None


def _diagnostics(exc):
    # SDK response bodies and URLs can include source, tokens and signed parameters.
    result = {}
    for key in ("code", "request_id"):
        value = str(getattr(exc, key, "") or "")
        if re.fullmatch(r"[A-Za-z0-9_.-]{1,96}", value):
            result[key] = value
    return result


def _publish(backend, target, content, dry_run):
    step = "preflight"
    try:
        state = backend.inspect_udf(**target)
        if state == "registered":
            return state, "already_registered"
        if dry_run and state in _PLAN:
            return state, _PLAN[state]
        if not dry_run:
            project, schema, resource = target["project"], target["schema"], target["resource"]
            if state == "absent":
                step = "upload"
                backend.create_udf_resource(project, schema, resource, content)
                step = "verify_upload"
                state = backend.inspect_udf(**target)
            if state == "uploaded":
                step = "register"
                backend.create_udf(project, schema, target["name"], target["class_name"], resource)
                step = "verify_function"
                state = backend.inspect_udf(**target)
            if state == "registered":
                return state, "registered"
    except Exception as exc:
        context = dict(target, step=step, upstream=_diagnostics(exc))
        if step == "preflight":
            raise _failure("UDF_PREFLIGHT_FAILED", "Cannot verify the existing function and resource.",
                           **context) from None
        # A lost response is not permission to issue another write, even if readback succeeds.
        try:
            state = backend.inspect_udf(**target)
        except Exception as read_error:
            context["read_error"] = _diagnostics(read_error)
            state = "unknown"
    else:
        context = dict(target, step=step)
        if state == "conflict":
            raise _failure("UDF_TARGET_CONFLICT", "An existing object differs from the approved pair.",
                           observed=state, **context)
    raise _failure("UDF_PUBLISH_UNVERIFIED", "Publication uncertain. Check remote state before any new write.",
                   observed=state, **context) from None


def publish_function(self, name, *, project, schema, class_name, filename, sha256, dry_run, allow_write):
    if dry_run == allow_write:
        raise ValidationError("Specify exactly one of --dry-run or --allow-write.")
    if (not dry_run or sha256 is not None) and not re.fullmatch(r"[0-9a-f]{64}", sha256 or ""):
        raise ValidationError("Provide the exact lower-case --sha256 from the approved dry run.")
    if project != self.config.default_project or schema != (self.config.default_schema or "default"):
        raise ValidationError("The project and schema must match the active MaxC context.")
    if not (re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_-]{0,127}", project)
            and re.fullmatch(_IDENTIFIER, schema) and re.fullmatch(_IDENTIFIER, name)):
        raise ValidationError("Use simple project, schema and function names.")
    if filename.endswith(".py"):
        valid = (re.fullmatch(_IDENTIFIER, filename[:-3])
                 and re.fullmatch(re.escape(filename[:-3]) + r"\." + _IDENTIFIER, class_name))
    else:
        valid = (re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_.-]{0,123}\.jar", filename)
                 and all(re.fullmatch(_IDENTIFIER, part) for part in class_name.split(".")))
    if not valid:
        raise ValidationError("Use a local module.py with module.Class or a local .jar with a Java class name.")
    content = _snapshot(self.cwd / filename)
    digest = hashlib.sha256(content).hexdigest()
    if sha256 is not None and digest != sha256:
        raise _failure("UDF_SOURCE_CHANGED", "The file differs from the approved SHA-256. Run preflight again.")
    target = dict(project=project, schema=schema, name=name, resource=filename,
                  class_name=class_name, sha256=digest, size=len(content))
    state, result = _publish(self.backend, target, content, dry_run)
    envelope = Envelope(
        command="meta.publish-function", status="success",
        data=dict(target, dry_run=dry_run, observed=state, result=result),
        metadata=dict(project=project, schema=schema),
    )
    self.log(envelope.command, envelope.status, dict(target, dry_run=dry_run, result=result))
    return envelope
