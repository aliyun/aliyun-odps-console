"""Opaque continuations for collections and paginated sources."""

import base64
import json
import re

from ..exceptions import ValidationError


def collection_cursor(offset, scope):
    payload = json.dumps({"offset": offset, "scope": scope}, separators=(",", ":"), sort_keys=True)
    return base64.urlsafe_b64encode(payload.encode()).decode()


def collection_offset(cursor, scope):
    if cursor is None:
        return 0
    try:
        if len(cursor) > 8192:
            raise ValueError("oversized cursor")
        value = json.loads(base64.b64decode(cursor, altchars=b"-_", validate=True))
        offset = value.get("offset") if isinstance(value, dict) else None
        if type(offset) is not int or not 0 < offset <= 10_000_000 or value.get("scope") != scope:
            raise ValueError("invalid offset or scope")
        return offset
    except (TypeError, ValueError, UnicodeError) as exc:
        raise ValidationError("Use the continuation cursor from the same command and scope.") from exc


def source_cursor(token, scope, *, state=None):
    fields = {"token": token, "scope": scope}
    if state is not None:
        fields["state"] = state
    payload = json.dumps(fields, separators=(",", ":"), sort_keys=True)
    return base64.urlsafe_b64encode(payload.encode()).decode()


def source_continuation(cursor, scope):
    if cursor is None:
        return None, None
    try:
        if len(cursor) > 8192:
            raise ValueError("oversized cursor")
        value = json.loads(base64.b64decode(cursor, altchars=b"-_", validate=True))
        token = value.get("token") if isinstance(value, dict) else None
        if not isinstance(token, str) or not token or len(token) > 4096 or value.get("scope") != scope:
            raise ValueError("invalid source token or scope")
        state = value.get("state")
        if state is not None and (not isinstance(state, str) or not re.fullmatch(r"[a-f0-9]{64}", state)):
            raise ValueError("invalid source continuation state")
        return token, state
    except (TypeError, ValueError, UnicodeError) as exc:
        raise ValidationError("Use the source continuation from the same command and scope.") from exc


def source_token(cursor, scope):
    return source_continuation(cursor, scope)[0]


def encode_cursor(offset: 'int', session_id: 'int | None' = None) -> 'str':
    """Encode cursor with short keys: s=session_id, o=offset."""
    payload: dict[str, int] = {"o": offset}
    if session_id is not None:
        payload["s"] = session_id
    return base64.urlsafe_b64encode(json.dumps(payload, separators=(",", ":")).encode("utf-8")).decode("utf-8")


def decode_cursor(cursor: 'str | None') -> 'tuple[int, int | None]':
    """Decode a cursor and return (offset, session_id)."""
    if not cursor:
        return 0, None
    try:
        payload = base64.urlsafe_b64decode(cursor.encode("utf-8")).decode("utf-8")
        value = json.loads(payload)
    except Exception as exc:
        raise ValidationError(
            "The cursor could not be parsed.",
            suggestion="Use the `next_cursor` returned by the previous response.",
        ) from exc
    offset = value.get("o")
    if not isinstance(offset, int) or offset < 0:
        raise ValidationError(
            "The cursor contains an invalid offset.",
            suggestion="Use the `next_cursor` returned by the previous response.",
        )
    session_id = value.get("s")
    if session_id is not None and (
        not isinstance(session_id, int) or isinstance(session_id, bool) or session_id <= 0
    ):
        raise ValidationError(
            "The cursor contains an invalid session identifier.",
            suggestion="Use the `next_cursor` returned by the previous response.",
        )
    return offset, session_id
