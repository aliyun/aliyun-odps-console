"""Validate the sections sent to Catalog before issuing a draft plan digest.

Reads and untouched sections remain forward compatible. Cross-section reference
integrity is a publish-time check: a draft may still be under construction.
"""

import math
import re

from ..exceptions import ValidationError

_NAME = r"[A-Za-z][A-Za-z0-9_]{0,127}"
_PARAMETER = r"[A-Za-z_][A-Za-z0-9_]{0,63}"
_AGGREGATE = re.compile(r"\b(SUM|AVG|COUNT|COUNT_DISTINCT|MIN|MAX)\s*\(", re.I)
_TIME_TYPES = "DATE DATETIME TIMESTAMP TIMESTAMP_NTZ"
_DATA_TYPES = "STRING INTEGER BIGINT DECIMAL DOUBLE BOOL " + _TIME_TYPES


def _object(item, path):
    if not isinstance(item, dict):
        raise ValidationError(f"{path} must be an object.")
    return item


def _text(obj, key, path, *, pattern=None):
    value = obj.get(key)
    if not isinstance(value, str) or not value.strip():
        raise ValidationError(f"{path}.{key} is required and must be a non-empty string.")
    if pattern and not re.fullmatch(pattern, value):
        raise ValidationError(f"{path}.{key} must match {pattern}.")
    return value


def _limit(obj, key, path, size=2048):
    if key in obj and (not isinstance(obj[key], str) or len(obj[key].encode("utf-8")) > size):
        raise ValidationError(f"{path}.{key} must be a string of at most {size} UTF-8 bytes.")


def _enum(obj, key, path, options, *, required=False):
    if key not in obj and not required:
        return
    if obj.get(key) not in options.split():
        raise ValidationError(f"{path}.{key} must be one of: {options}.")
    return obj[key]


def _string_lists(obj, path, *fields):
    for key in fields:
        if key in obj and (not isinstance(obj[key], list) or not all(isinstance(v, str) for v in obj[key])):
            raise ValidationError(f"{path}.{key} must be an array of strings.")


def _items(rows, path, key=None, pattern=None):
    if not isinstance(rows, list):
        raise ValidationError(f"{path} must be an array.")
    seen = set()
    for index, row in enumerate(rows):
        here = f"{path}[{index}]"
        _object(row, here)
        if key:
            name = _text(row, key, here, pattern=pattern)
            if name in seen:
                raise ValidationError(f"{here}.{key} duplicates another entry in {path}.")
            seen.add(name)
        yield row, here


def _model(model):
    root = "content.semanticModel"
    for table, path in _items(model.get("logicalTables", []), root + ".logicalTables", "name", _NAME):
        _text(table, "baseTable", path)
        _limit(table, "usageGuidance", path)
        _string_lists(table, path, "synonyms")
        for key, types in (("dimensions", _DATA_TYPES), ("timeDimensions", _TIME_TYPES)):
            for dim, where in _items(table.get(key, []), f"{path}.{key}", "name", _NAME):
                _text(dim, "expr", where)
                _enum(dim, "dataType", where, types)
                if key == "dimensions":
                    _limit(dim, "usageGuidance", where)
                    _string_lists(dim, where, "synonyms", "sampleValues", "tags")
                    if not isinstance(dim.get("isEnum", False), bool):
                        raise ValidationError(f"{where}.isEnum must be a boolean.")
                    if dim.get("isEnum") and not dim.get("enumValues"):
                        raise ValidationError(f"{where}.enumValues is required when isEnum is true.")
                    for value, at in _items(dim.get("enumValues", []), where + ".enumValues"):
                        _text(value, "value", at)
    for item, path in _items(model.get("namedFilters", []), root + ".namedFilters", "name", _NAME):
        _text(item, "sqlFragment", path)
        _string_lists(item, path, "applicableTables")
    for rel, path in _items(model.get("approvedRelationships", []), root + ".approvedRelationships", "name"):
        _text(rel, "leftTable", path)
        _text(rel, "rightTable", path)
        if rel.get("relationshipColumns") == []:
            raise ValidationError(f"{path}.relationshipColumns cannot be empty when supplied.")
        for pair, at in _items(rel.get("relationshipColumns", []), path + ".relationshipColumns"):
            _text(pair, "leftColumn", at)
            _text(pair, "rightColumn", at)


def _metric(metric, path):
    if "logicalTable" in metric:
        raise ValidationError(f"{path}.logicalTable is not supported. Use baseLogicalTable for a MEASURE.")
    _limit(metric, "usageGuidance", path)
    _string_lists(metric, path, "synonyms", "filterRefs", "typicalQuestions", "tags", "nonAdditiveDimensions")
    kind = _enum(metric, "semanticType", path, "MEASURE CALCULATED_METRIC", required=True)
    _enum(metric, "dataType", path, _DATA_TYPES)
    if kind == "MEASURE":
        _text(metric, "baseLogicalTable", path)
        expr = _text(metric, "expr", path)
        if _AGGREGATE.search(expr):
            raise ValidationError(f"{path}.expr must be a row expression. Set defaultAggregation separately.")
        _enum(metric, "defaultAggregation", path, "SUM AVG COUNT COUNT_DISTINCT MIN MAX")
        if "derivedMetric" in metric:
            raise ValidationError(f"{path}.derivedMetric is not allowed for a MEASURE.")
    else:
        for field in ("expr", "baseLogicalTable", "defaultAggregation"):
            if field in metric and (field == "defaultAggregation" or metric[field] != ""):
                raise ValidationError(f"{path}.{field} conflicts with CALCULATED_METRIC.")
        derived = _object(metric.get("derivedMetric"), path + ".derivedMetric")
        _text(derived, "formula", path + ".derivedMetric")
        _string_lists(derived, path + ".derivedMetric", "refMetrics")
        _enum(derived, "resultDataType", path + ".derivedMetric", _DATA_TYPES)
    _enum(metric, "additivityType", path, "ADDITIVE SEMI_ADDITIVE NON_ADDITIVE")
    if metric.get("additivityType") == "SEMI_ADDITIVE":
        dims = metric.get("nonAdditiveDimensions")
        if not dims or not all(dims):
            raise ValidationError(f"{path}.nonAdditiveDimensions must contain dimension names.")
        _enum(metric, "semiAdditiveAggregation", path, "LAST_VALUE FIRST_VALUE AVG MIN MAX", required=True)
    fmt = _object(metric.get("format", {}), path + ".format")
    if fmt.get("type") == "CURRENCY":
        _text(fmt, "currencyCode", path + ".format", pattern=r"[A-Z]{3}")


def _query(query, path):
    sql, template = query.get("sql"), query.get("sqlTemplate")
    for field in ("sql", "sqlTemplate"):
        _limit(query, field, path, 16384)
    if bool(sql) == bool(template):
        raise ValidationError(f"{path} requires exactly one of sql or sqlTemplate.")
    _enum(query, "trustLevel", path, "STRICT TEMPLATE REFERENCE")
    if query.get("trustLevel") == "STRICT" and not sql:
        raise ValidationError(f"{path}.sql is required for STRICT trust.")
    params = {p["name"] for p, _ in _items(query.get("parameters", []), path + ".parameters", "name", _PARAMETER)}
    if template and set(re.findall(r"\{(" + _PARAMETER + r")\}", template)) - params:
        raise ValidationError(f"{path}.sqlTemplate references an undeclared parameter.")
    if "costEstimate" in query:
        cost = _object(query["costEstimate"], path + ".costEstimate")
        method = _enum(cost, "method", path + ".costEstimate", "COST_SQL EXPLAIN", required=True)
        if method == "COST_SQL":
            for key in ("complexity", "udf", "inputBytes"):
                number = cost.get(key, 0)
                if type(number) not in (int, float) or number < 0 or (isinstance(number, float) and not math.isfinite(number)):
                    raise ValidationError(f"{path}.costEstimate.{key} must be non-negative.")
    if "questionProvenance" in query and not query["questionProvenance"]:
        raise ValidationError(f"{path}.questionProvenance cannot be empty.")


def validate_changes(content, metadata):
    _limit(metadata, "description", "object")
    tags = metadata.get("tags", [])
    if len(tags) > 20 or len(set(tags)) != len(tags) or any(not t or len(t.encode()) > 64 for t in tags):
        raise ValidationError("object.tags accepts up to 20 distinct, non-empty tags of at most 64 bytes.")
    _model(content.get("semanticModel", {}))
    for metric, path in _items(content.get("metricDefinitions", []), "content.metricDefinitions", "name", _NAME):
        _metric(metric, path)
    instructions = content.get("instructions", {})
    _string_lists(instructions, "content.instructions", "dialectNotes", "supportedFunctions",
                  "unsupportedStandardSql", "timeConventions")
    if "generalGuidance" in instructions and not isinstance(instructions["generalGuidance"], str):
        raise ValidationError("content.instructions.generalGuidance must be a string.")
    for item, path in _items(instructions.get("defaultFilters", []), "content.instructions.defaultFilters"):
        _enum(item, "scope", path, "TABLE")
        _text(item, "table", path)
        _text(item, "sqlFragment", path)
    for rule, path in _items(instructions.get("businessRules", []), "content.instructions.businessRules", "id"):
        _string_lists(rule, path, "affectedMetrics")
    for query, path in _items(content.get("verifiedQueries", []), "content.verifiedQueries", "name"):
        _query(query, path)
    for term, path in _items(content.get("glossary", []), "content.glossary", "term"):
        _limit(term, "definition", path)
        _string_lists(term, path, "alsoKnownAs", "applicableTables")
    questions = content.get("benchmarks", {}).get("questions", [])
    for question, path in _items(questions, "content.benchmarks.questions", "id"):
        if "question" in question and not isinstance(question["question"], str):
            raise ValidationError(f"{path}.question must be a string.")
