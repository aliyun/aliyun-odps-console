"""Count each visible FE instance once, independent of quota assignment."""

from collections import Counter, defaultdict, deque
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from time import monotonic

from ..backends.fe.inspection import InspectionReader
from ..exceptions import BackendConnectionError, MaxCError
from .operations import path_id, short_name

WORKERS = 8
MAX_PROJECTS = 512
MAX_PAGES = 640
MAX_PROJECT_PAGES = 12
MAX_INSTANCES = 2000
MAX_TASK_READS = 512
SCAN_SECONDS = 35


def _bounded(pool, queue, read, deadline, limit):
    """Keep at most one request per worker in flight. Callers may enqueue next pages."""
    pending = {}
    while pending or queue:
        while queue and len(pending) < WORKERS and limit > 0 and monotonic() < deadline:
            limit -= 1
            key = queue.popleft()
            pending[pool.submit(read, *key)] = key
        if not pending:
            break
        done, _ = wait(pending, return_when=FIRST_COMPLETED)
        for future in done:
            key = pending.pop(future)
            try:
                value = future.result()
            except (MaxCError, TimeoutError) as exc:
                value = exc
            yield key, value


def _interleave(by_project):
    """Round-robin in linear time even if project sizes are very uneven."""
    queues = deque(deque(items) for items in by_project.values())
    while queues:
        queue = queues.popleft()
        yield queue.popleft()
        if queue:
            queues.append(queue)


def inspect_jobs(client, region, project, window, start, end, statuses):
    deadline = monotonic() + SCAN_SECONDS
    reader = InspectionReader(client, deadline)
    issues = Counter()
    examples = []
    projects = set()
    pages = 0

    def issue(reason, name=None):
        issues[reason] += 1
        if name and len(examples) < 5:
            examples.append({"project": name, "reason": reason})

    if project:
        projects.add(project)
    else:
        marker = None
        visited = set()
        while True:
            try:
                names, marker = reader.projects(region, marker)
                pages += 1
                projects.update(short_name(name) for name in names)
            except (MaxCError, TimeoutError) as exc:
                if not pages:
                    if isinstance(exc, TimeoutError):
                        raise BackendConnectionError("Project discovery timed out.") from exc
                    raise
                issue(getattr(exc, "error_code", "deadline"))
                break
            if len(projects) > MAX_PROJECTS or (marker and len(projects) == MAX_PROJECTS):
                issue("projectLimit")
                projects = set(sorted(projects)[:MAX_PROJECTS])
                break
            if not marker:
                break
            if marker in visited or pages >= MAX_PROJECT_PAGES:
                issue("projectPagination")
                break
            visited.add(marker)

    discovered = len(projects) if not issues else None
    queue = deque((name, None) for name in sorted(projects))
    listed = set()
    cursors = set()
    seen = {}
    failures = []
    reads = 0

    def page(name, cursor):
        return reader.instances(name, start, end, cursor)

    with ThreadPoolExecutor(max_workers=WORKERS) as pool:
        for (name, cursor), result in _bounded(pool, queue, page, deadline, MAX_PAGES - pages):
            pages += 1
            if isinstance(result, Exception):
                issue(getattr(result, "error_code", "deadline"), name)
                continue
            rows, marker = result
            try:
                for instance, state in rows:
                    key = (name, path_id(instance))
                    if key in seen and seen[key] != state:
                        issue("stateChanged", name)
                    if key not in seen and len(seen) >= MAX_INSTANCES:
                        issue("instanceLimit", name)
                        break
                    seen[key] = state
            except MaxCError:
                issue("invalidInstance", name)
                continue
            if issues["instanceLimit"]:
                break
            if not marker:
                listed.add(name)
            elif (name, marker) in cursors:
                issue("repeatedMarker", name)
            else:
                cursors.add((name, marker))
                queue.append((name, marker))
        if queue and not issues["instanceLimit"]:
            issue("pageLimit" if pages >= MAX_PAGES else "deadline")

        # Interleave active projects. A large project must not consume every detail read.
        by_project = defaultdict(list)
        for key, state in sorted(seen.items()):
            if state == "terminated":
                by_project[key[0]].append(key)
            elif state == "failed":
                failures.append(key)
        tasks = deque(_interleave(by_project))
        counts = Counter(state for state in seen.values() if state in ("running", "suspended", "failed"))
        unknown = len(seen) - len(tasks) - sum(counts.values())
        if unknown:
            issue("unknownLifecycle")
        need_terminal = bool(set(statuses) & {"terminated", "failed", "cancelled"})
        if not need_terminal:
            tasks.clear()
        for (name, instance), state in _bounded(pool, tasks, reader.outcome, deadline, MAX_TASK_READS):
            reads += 1
            if isinstance(state, Exception):
                issue(getattr(state, "error_code", "deadline"), name)
                continue
            counts[state] += 1
            if state == "failed":
                failures.append((name, instance))
        if tasks:
            issue("taskLimit" if reads >= MAX_TASK_READS else "deadline")

    if not listed and not seen and issues:
        raise BackendConnectionError("No visible project could be inspected.", context={"issues": dict(issues)})
    complete = not issues
    total = counts["terminated"] + counts["failed"]
    rates = None
    if need_terminal and complete and total and not counts["running"] and not counts["suspended"]:
        rates = {"success": counts["terminated"] / total, "failure": counts["failed"] / total,
                 "denominator": total}
    outcomes = None
    if need_terminal:
        outcomes = {
            "success": counts["terminated"], "failed": counts["failed"], "cancelled": counts["cancelled"],
            "running": counts["running"], "suspended": counts["suspended"], "unknown": len(seen) - sum(counts.values()),
        }
    return {
        "scope": {"project": project} if project else "principal", "region": region, "window": window,
        "windowTimeField": "instance.start_time",
        "counts": {s: counts[s] if complete and s != "submitted" else None for s in statuses},
        "outcomes": outcomes, "rates": rates,
        "failedExamples": [
            {"project": name, "instanceId": iid} for name, iid in sorted(failures)[:5]
        ] if need_terminal else [],
        "coverage": {
            "basis": "visible-fe-instances", "complete": complete, "snapshotStable": False,
            "retentionVerified": False, "projectsDiscovered": discovered,
            "projectsSelected": len(projects), "projectsListed": len(listed),
            "instancesSeen": len(seen), "pages": pages, "taskReads": reads,
            "issues": dict(issues), "issueExamples": examples,
            "unsupportedStatuses": [s for s in statuses if s == "submitted"],
        },
        "provenance": {"provider": "MaxCompute FE", "action": "ListInstances", "terminal": "GetTaskStatus"},
    }
