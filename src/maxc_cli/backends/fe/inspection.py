"""Bounded reads of the same FE resources used by PyODPS instance listing."""

from email.utils import parsedate_to_datetime
from threading import Lock
from time import monotonic, sleep
from urllib.parse import quote
from xml.etree import ElementTree

from ...exceptions import BackendConnectionError, FeatureUnavailableError, MaxCError
from .errors import translate_odps_error


def terminal_outcome(states):
    """Map a complete set of task states to the job list terminal vocabulary."""
    if not states or None in states:
        raise FeatureUnavailableError("FE did not return every task state needed for the filter.")
    if "FAILED" in states:
        return "failed"
    if states == {"SUCCESS"}:
        return "terminated"
    if states <= {"SUCCESS", "CANCELLED"}:
        return "cancelled"
    raise FeatureUnavailableError("FE did not return a final outcome for every task.")


# Keep independent project and task workers within one per-command request budget.
REQUESTS_PER_SECOND = 40


class InspectionReader:
    """Read one signed page per call so pagination and timeouts share a scan budget."""

    def __init__(self, client, deadline):
        self.root = client.projects.resource()
        clone = getattr(client.rest, "with_retry_enabled", None)
        self.rest = clone(False) if clone else client.rest
        self.deadline = deadline
        self._lock = Lock()
        self._next_read = 0.0

    def _read(self, path, tag, **kwargs):
        with self._lock:
            now = monotonic()
            slot = max(now, self._next_read)
            self._next_read = slot + 1 / REQUESTS_PER_SECOND
        if slot >= self.deadline:
            raise TimeoutError
        if slot > now:
            sleep(slot - now)
        remaining = self.deadline - monotonic()
        if remaining <= 0:
            raise TimeoutError
        try:
            response = self.rest.get(self.root + path, timeout=min(remaining, 4), **kwargs)
            root = ElementTree.fromstring(response.content)
            if root.tag != tag:
                raise BackendConnectionError(f"FE returned an invalid {tag} response.")
            return root
        except MaxCError:
            raise
        except Exception as exc:
            raise translate_odps_error(exc, "job") from exc

    def projects(self, region, marker):
        params = {"expectmarker": "true", "maxitems": 100}
        if region:
            params["region"] = region
        if marker:
            params["marker"] = marker
        root = self._read("", "Projects", params=params)
        return [p.findtext("Name") for p in root.findall("Project")], root.findtext("Marker")

    def instances(self, project, start, end, marker):
        params = {"daterange": f"{start}:{end}", "maxitems": 100, "onlyowner": "no"}
        if marker:
            params["marker"] = marker
        root = self._read(f"/{project}/instances", "Instances", params=params, curr_project=project)
        rows = []
        for row in root.findall("Instance"):
            try:
                stamp = parsedate_to_datetime(row.findtext("StartTime") or "")
                if stamp.tzinfo is None:
                    raise ValueError
                if start <= stamp.timestamp() < end:
                    state = (row.findtext("Status") or "").lower()
                    # An FE brief describes just one task. A failure proves the outcome,
                    # but a success cannot establish that every sibling succeeded.
                    if state == "terminated" and (row.findtext("TaskStatus") or "").upper() == "FAILED":
                        state = "failed"
                    rows.append((row.findtext("Name"), state))
            except (ValueError, TypeError, OverflowError) as exc:
                raise BackendConnectionError("FE returned an invalid instance start time.") from exc
        return rows, root.findtext("Marker")

    def outcome(self, project, instance):
        path = f"/{project}/instances/{quote(instance, safe='')}"
        root = self._read(path, "Instance", action="taskstatus", curr_project=project)
        if root.findtext("Name", instance) != instance:
            raise BackendConnectionError("FE returned task states for a different instance.")
        states = {(task.findtext("Status") or "").upper() or None for task in root.findall("Tasks/Task")}
        return terminal_outcome(states)
