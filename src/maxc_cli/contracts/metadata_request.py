"""Structured metadata input. Validate a whole batch before accessing any source."""

import re

from ..exceptions import ValidationError


def metadata_request(request, *, sections, table_only=False):
    if set(request) - {"targets", "sections"}:
        raise ValidationError("Metadata batch input accepts targets and sections.")
    targets = request.get("targets")
    chosen = request.get("sections", ["properties"] if isinstance(targets, list) and targets
                         and isinstance(targets[0], dict) and targets[0].get("kind") == "project" else list(sections))
    if (not isinstance(chosen, list) or not chosen or not all(isinstance(key, str) for key in chosen)
            or len(set(chosen)) != len(chosen) or set(chosen) - set(sections)):
        raise ValidationError("Select distinct supported metadata sections.")
    if not isinstance(targets, list) or not 1 <= len(targets) <= 16:
        raise ValidationError("Specify 1 to 16 explicit metadata targets.")
    kinds = set()
    normalized = []
    for item in targets:
        if not isinstance(item, dict) or set(item) - {"kind", "project", "schema", "name"}:
            raise ValidationError("Every target needs a kind and an exact object name.")
        kind = item.get("kind", "table")
        name = item.get("name")
        project = item.get("project", name if kind == "project" else None)
        schema = item.get("schema")
        if (kind not in ("project", "table") or table_only and kind != "table"
                or not project or not name or kind == "project" and (schema is not None or name != project)):
            raise ValidationError("Use explicit table targets or standalone project targets.")
        for value in (name, project, schema):
            if value is not None and (not isinstance(value, str) or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_-]{0,254}", value)):
                raise ValidationError("Metadata targets use short names with separate project and schema fields.")
        kinds.add(kind)
        normalized.append({"kind": kind, "project": project, "schema": schema, "name": name})
    if len(kinds) != 1:
        raise ValidationError("A metadata batch must contain one target kind.")
    return normalized, chosen
