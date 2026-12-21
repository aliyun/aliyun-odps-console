"""Bounded, per-caller reads of explicit project/user permission documents."""

from queue import Empty, Queue
from threading import Event, Thread
from time import monotonic

from ..exceptions import MaxCError

_MAX_WORKERS = 8
_DEADLINE_SECONDS = 30
_FIELDS = {"acl": dict, "policy": dict, "roles": list, "superPrivileges": list, "creator": list}


def _grant_sample(groups):
    sample = {}
    count = 0
    for subject, grants in groups.items():
        entries = []
        for grant in grants[:max(0, 3 - count)]:
            entry = {}
            for field in ("effect", "action", "resource"):
                if field in grant:
                    value = grant[field]
                    entry[field] = ([str(v)[:256] for v in value[:5]] if isinstance(value, list)
                                    else str(value)[:256])
            entries.append(entry)
        if entries:
            sample.setdefault(subject[:256], []).extend(entries)
        count += len(grants)
    return sample, count


def permission_evidence(result, level):
    data = result.get("permissions") or {}
    missing = [key for key, kind in _FIELDS.items() if not isinstance(data.get(key), kind)]
    if len(missing) == len(_FIELDS):
        return {**result, "status": "failed", "code": "MISSING_PERMISSION_DOCUMENT",
                "message": "The source returned no permission evidence.", "missingFields": missing,
                "retriable": False}
    counts = {}
    evidence = {}
    for key, kind in _FIELDS.items():
        if key in missing:
            continue
        if kind is dict:
            evidence[key], counts[key] = _grant_sample(data[key])
        else:
            evidence[key] = [value[:256] for value in data[key][:20]]
            counts[key] = len(data[key])
    truncated = level == "summary" and any(value != data[key] for key, value in evidence.items())
    return {**result, "status": "completed", "counts": counts, "missingFields": missing,
            "permissions": evidence if level == "summary" else data, "detailRequired": truncated,
            "evidenceComplete": not missing and not truncated}


def _collect(target, read, level):
    try:
        return permission_evidence(read(target), level)
    except MaxCError as exc:
        return {"target": target, "status": "failed", "code": exc.error_code,
                "message": exc.message[:512], "retriable": exc.recoverable}
    except Exception:
        return {"target": target, "status": "failed", "code": "EXECUTION_FAILED",
                "message": "The source permission lookup failed.", "retriable": False}


def read_permission_batch(pairs, level, read):
    targets = [{"project": project, "userName": user} for project, user in dict.fromkeys(pairs)]
    waiting = Queue()
    finished = Queue()
    stop = Event()
    for index in range(len(targets)):
        waiting.put(index)
    deadline = monotonic() + _DEADLINE_SECONDS

    def worker():
        while not stop.is_set() and monotonic() < deadline:
            try:
                index = waiting.get_nowait()
            except Empty:
                return
            finished.put((index, _collect(targets[index], read, level)))

    # A synchronous FE call may block past the batch deadline. Daemon workers
    # let the CLI exit without waiting for the socket or starting another wave.
    items = [{"target": target, "status": "failed", "code": "TIMEOUT",
              "message": "Permission batch deadline reached.", "retriable": True} for target in targets]
    try:
        for _ in range(min(_MAX_WORKERS, len(targets))):
            Thread(target=worker, daemon=True).start()
        for _ in targets:
            try:
                index, result = finished.get(timeout=max(0, deadline - monotonic()))
            except Empty:
                break
            items[index] = result
    finally:
        stop.set()

    succeeded = sum(item["status"] == "completed" for item in items)
    return {
        "requestedCount": len(pairs), "uniqueCount": len(items), "duplicateCount": len(pairs) - len(items),
        "detailLevel": level, "successCount": succeeded, "errorCount": len(items) - succeeded,
        "collectionComplete": succeeded == len(items),
        "complete": all(item.get("evidenceComplete", False) for item in items),
        "detailPrincipals": [item["target"] for item in items if item.get("detailRequired")],
        "items": items,
    }
