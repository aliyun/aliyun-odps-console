"""Advisory checks only. Never change a reviewed schedule or its fingerprint."""

import re
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

_BUFFER = timedelta(minutes=10)
_RULE = (
    "Immediately: same-day execution requires a trigger more than 10 minutes after "
    "production publication. Earlier slots can be skipped even with Success status."
)


def _daily_deadline(node, now):
    # Only resolve an unambiguous fixed daily Quartz time. Don't approximate
    # calendars, other cron dialects or a repeated / missing local hour.
    match = re.fullmatch(r"(\d{1,2}) +(\d{1,2}) +(\d{1,2}) +\* +\* +\?", str(node.get("cron")))
    if not match:
        return None
    try:
        zone = ZoneInfo(node.get("timezone"))
        local = now.astimezone(zone)
        today = local.date()
        for key in ("start_time", "end_time"):
            value = node.get(key)
            if value:
                day = datetime.strptime(value, "%Y-%m-%d %H:%M:%S").date()
                if (key == "start_time" and day > today) or (key == "end_time" and day < today):
                    return None
        second, minute, hour = map(int, match.groups())
        slot = local.replace(hour=hour, minute=minute, second=second, microsecond=0)
        if slot.replace(fold=0).utcoffset() != slot.replace(fold=1).utcoffset():
            return None
        return (slot.astimezone(timezone.utc) - _BUFFER).astimezone(zone)
    except (ValueError, KeyError, TypeError, OverflowError):
        return None


def schedule_warnings(node, *, now=None):
    if node.get("recurrence") != "Normal":
        return []
    messages = []
    end = node.get("end_time")
    if end and isinstance(end, str) and not end.endswith(" 00:00:00") and not node.get("task_id"):
        messages.append(
            "First publication can return end_time at midnight on the requested date. "
            "Check deployment verify and the actual instance. Do not rely on a sub-day cutoff."
        )
    if node.get("instance_mode") != "Immediately":
        return messages
    now = now or datetime.now(timezone.utc)
    deadline = _daily_deadline(node, now)
    if deadline is None:
        messages.append(_RULE)
    elif now.timestamp() >= deadline.timestamp():
        messages.append(
            f"{_RULE} Today's publication deadline ({deadline.isoformat()}) has passed. "
            "Check the instance if published. Otherwise review a later cron and re-plan."
        )
    else:
        messages.append(
            f"{_RULE} For today's slot finish publishing strictly before {deadline.isoformat()}."
        )
    return messages
