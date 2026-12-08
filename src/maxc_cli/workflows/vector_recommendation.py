#!/usr/bin/env python3
"""Deterministic first recommendation for a MaxCompute HGraph index.

The script is intentionally offline: it accepts verified metadata as JSON,
calculates one starting configuration, and emits SQL drafts without executing
MaxCompute commands.
"""

from __future__ import annotations

import hashlib
import json
import math
import re
from dataclasses import asdict, dataclass
from typing import Any

ENGINE_NAME = "maxcompute-vector-index-recommendation"
ENGINE_VERSION = "0.4.3"
IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
QUALIFIED_IDENTIFIER = re.compile(
    r"^[A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z_][A-Za-z0-9_]*){0,2}$"
)
PARTITION_TERM = re.compile(r"^([A-Za-z_][A-Za-z0-9_]*)\s*=\s*(.+)$")
# A quoted partition value stays a plain literal: no quote, no backslash escape and no
# statement or comment marker can ever reach the rendered WHERE/PARTITION clauses.
PARTITION_QUOTED_VALUE = re.compile(r"^'([^'\\;\r\n]*)'$")
PARTITION_NUMERIC_VALUE = re.compile(r"^-?\d+(?:\.\d+)?$")
COMMENT_MARKER = re.compile(r"--|/\*|\*/")

CREATE_TABLE_HEADER = re.compile(r"(?is)^\s*CREATE\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?")
TABLE_IDENTIFIER = r"(?:`[A-Za-z_][A-Za-z0-9_]*`|[A-Za-z_][A-Za-z0-9_]*)"
TABLE_NAME = re.compile(rf"{TABLE_IDENTIFIER}(?:\.{TABLE_IDENTIFIER}){{0,2}}")
SYSTEM_CLUSTERING_CLAUSE = re.compile(
    r"(?is)\b(?:RANGE\s+CLUSTERED\s+BY|SORTED\s+BY)\s*"
    r"\((?P<columns>[^()]*)\)"
)
SYSTEM_CLUSTERING_COLUMN = re.compile(r"(?is)\s*(?:`__row_id`|__row_id)(?:\s+(?:ASC|DESC))?\s*")
CLUSTERING_KEYWORD = re.compile(r"(?is)\b(?:CLUSTERED|SORTED)\s+BY\b")
BUCKETS_CLAUSE = re.compile(r"(?is)\bINTO\s+(\d+)\s+BUCKETS\b")
PARTITIONED_BY = re.compile(r"(?is)\bPARTITIONED\s+BY\b")
LIFECYCLE_CLAUSE = re.compile(r"(?is)\bLIFECYCLE\s+\d+")


class RecommendationError(ValueError):
    """Raised when a request violates the recommendation contract."""


@dataclass(frozen=True)
class UserInput:
    base_table: str
    base_vector_col: str
    base_id_col: str
    query_table: str
    query_vector_col: str
    query_id_col: str
    distance_type: str
    topK: int
    base_table_ddl: str
    base_partition: str | None = None
    query_partition: str | None = None
    target_recall: float = 0.95
    max_build_minutes: float | None = None
    single_job_quota: int | None = None
    index_algorithm: str = "hgraph"

    @classmethod
    def from_dict(cls, value: dict[str, Any]) -> UserInput:
        try:
            result = cls(**value)
        except TypeError as exc:
            raise RecommendationError(f"invalid user_input: {exc}") from exc
        result.validate()
        return result

    def validate(self) -> None:
        _validate_qualified_identifier("base_table", self.base_table)
        _validate_qualified_identifier("query_table", self.query_table)
        for name in (
            "base_vector_col",
            "base_id_col",
            "query_vector_col",
            "query_id_col",
        ):
            _validate_identifier(name, getattr(self, name))
        if self.base_id_col == self.base_vector_col:
            raise RecommendationError("base_id_col and base_vector_col must differ")
        if self.query_id_col == self.query_vector_col:
            raise RecommendationError("query_id_col and query_vector_col must differ")
        if not isinstance(self.distance_type, str) or self.distance_type.lower() not in {
            "l2",
            "euclidean",
            "cosine",
            "dot_product",
        }:
            raise RecommendationError(f"unsupported distance_type: {self.distance_type}")
        if not isinstance(self.topK, int) or isinstance(self.topK, bool) or self.topK < 1:
            raise RecommendationError("topK must be a positive integer")
        if (
            not isinstance(self.target_recall, (int, float))
            or isinstance(self.target_recall, bool)
            or not 0 < self.target_recall <= 1
        ):
            raise RecommendationError("target_recall must be in (0, 1]")
        if self.max_build_minutes is not None and (
            not isinstance(self.max_build_minutes, (int, float))
            or isinstance(self.max_build_minutes, bool)
            or self.max_build_minutes <= 0
        ):
            raise RecommendationError("max_build_minutes must be a positive number")
        if self.single_job_quota is not None and (
            not isinstance(self.single_job_quota, int)
            or isinstance(self.single_job_quota, bool)
            or self.single_job_quota <= 0
        ):
            raise RecommendationError("single_job_quota must be a positive integer")
        if not isinstance(self.index_algorithm, str) or self.index_algorithm.lower() != "hgraph":
            raise RecommendationError("the first recommendation supports only hgraph")
        _parse_partition(self.base_partition)
        _parse_partition(self.query_partition)
        _validate_base_ddl(self.base_table_ddl, self.base_table, self.base_partition)

    @property
    def canonical_distance(self) -> str:
        return "l2" if self.distance_type.lower() == "euclidean" else self.distance_type.lower()


@dataclass(frozen=True)
class DraftContext:
    """Verified, collision-free names used only to render reviewable SQL."""

    shadow_table: str
    index_name: str

    @classmethod
    def from_dict(cls, value: dict[str, Any], user_input: UserInput) -> DraftContext:
        try:
            result = cls(**value)
        except TypeError as exc:
            raise RecommendationError(f"invalid draft_context: {exc}") from exc
        _validate_qualified_identifier("draft_context.shadow_table", result.shadow_table)
        _validate_identifier("draft_context.index_name", result.index_name)
        if result.index_name != result.index_name.lower():
            raise RecommendationError("draft_context.index_name must be lowercase")
        if result.shadow_table.lower() in {
            user_input.base_table.lower(),
            user_input.query_table.lower(),
        }:
            raise RecommendationError("draft shadow_table must differ from source tables")
        return result


@dataclass(frozen=True)
class DataProbe:
    base_rows: int
    dim: int
    query_rows: int | None = None
    base_bytes: int | None = None

    @classmethod
    def from_dict(cls, value: dict[str, Any]) -> DataProbe:
        try:
            result = cls(**value)
        except TypeError as exc:
            raise RecommendationError(f"invalid data_probe: {exc}") from exc
        if not isinstance(result.base_rows, int) or isinstance(result.base_rows, bool) or result.base_rows < 1:
            raise RecommendationError("data_probe.base_rows must be a positive integer")
        if not isinstance(result.dim, int) or isinstance(result.dim, bool) or result.dim < 1:
            raise RecommendationError("data_probe.dim must be a positive integer")
        if result.query_rows is not None and (
            not isinstance(result.query_rows, int)
            or isinstance(result.query_rows, bool)
            or result.query_rows < 0
        ):
            raise RecommendationError("data_probe.query_rows must be a non-negative integer")
        if result.base_bytes is not None and (
            not isinstance(result.base_bytes, int)
            or isinstance(result.base_bytes, bool)
            or result.base_bytes < 0
        ):
            raise RecommendationError("data_probe.base_bytes must be a non-negative integer")
        return result


@dataclass(frozen=True)
class GraphFormulaResult:
    """Formula-derived graph parameters and their auditable intermediates."""

    max_degree: int
    ef_construction: int
    ef_search: int
    log10_rows: float
    intrinsic_dim_estimate: float
    scale_factor: float
    recall_factor: float
    search_redundancy: float
    ef_construction_formula: int
    ef_search_formula: int


@dataclass(frozen=True)
class Calibration:
    server_mem_budget_mb: float = 1280.0
    safety_factor: float = 0.70
    graph_bytes_per_row: float = 100.0
    build_cores: int = 4
    query_plan_mem_mb: int = 3072
    server_plan_cpu: int = 2400


def _validate_identifier(field: str, value: str) -> None:
    if not isinstance(value, str) or not IDENTIFIER.fullmatch(value):
        raise RecommendationError(f"{field} must be an unquoted MaxCompute identifier")


def _validate_qualified_identifier(field: str, value: str) -> None:
    if not isinstance(value, str) or not QUALIFIED_IDENTIFIER.fullmatch(value):
        raise RecommendationError(f"{field} must contain one to three identifier segments")


def _partition_term(term: str) -> tuple[str, str]:
    """Accept one `<column>=<literal>` equality term and reject anything composable."""
    match = PARTITION_TERM.fullmatch(term)
    if not match:
        raise RecommendationError(
            "partition predicate accepts only equality terms joined by AND"
        )
    name, value = match.group(1), match.group(2).strip()
    quoted = PARTITION_QUOTED_VALUE.fullmatch(value)
    if quoted:
        if COMMENT_MARKER.search(quoted.group(1)):
            raise RecommendationError(
                "partition predicate must not contain comment or statement markers"
            )
        return name, value
    if PARTITION_NUMERIC_VALUE.fullmatch(value):
        return name, value
    raise RecommendationError(
        "partition value must be a plain quoted literal or a number; "
        "backslash escapes, doubled quotes, semicolons and comments are rejected"
    )


def _parse_partition(predicate: str | None) -> list[tuple[str, str]]:
    if predicate is None:
        return []
    if not isinstance(predicate, str) or not predicate.strip():
        raise RecommendationError("partition predicate must be null or a non-empty string")
    terms = re.split(r"\s+AND\s+", predicate.strip(), flags=re.IGNORECASE)
    parsed = [_partition_term(term.strip()) for term in terms]
    if len({name.lower() for name, _ in parsed}) != len(parsed):
        raise RecommendationError("partition predicate repeats a partition column")
    return parsed


def _partition_where(predicate: str | None) -> str:
    """Render the WHERE clause from validated terms instead of echoing the raw predicate."""
    terms = _parse_partition(predicate)
    if not terms:
        return ""
    return " WHERE " + " AND ".join(f"{name}={value}" for name, value in terms)


def _partition_clause(predicate: str | None) -> str:
    terms = _parse_partition(predicate)
    if not terms:
        return ""
    return " PARTITION (" + ", ".join(f"{name}={value}" for name, value in terms) + ")"


def _ddl_code_mask(sql: str) -> str:
    """Mask quoted text and comments while preserving offsets for DDL matching."""
    masked = list(sql)
    index = 0
    while index < len(sql):
        start = index
        if sql[index] in "'\"`":
            quote = sql[index]
            index += 1
            while index < len(sql):
                if sql[index] == "\\":
                    index += 2
                elif sql[index] == quote:
                    index += 1
                    if index < len(sql) and sql[index] == quote:
                        index += 1
                    else:
                        break
                else:
                    index += 1
            else:
                raise RecommendationError("base_table_ddl contains an unterminated quote")
        elif sql.startswith("--", index):
            newline = sql.find("\n", index)
            index = len(sql) if newline < 0 else newline
        elif sql.startswith("/*", index):
            end = sql.find("*/", index + 2)
            if end < 0:
                raise RecommendationError("base_table_ddl contains an unterminated comment")
            index = end + 2
        else:
            index += 1
            continue
        for offset in range(start, min(index, len(sql))):
            if sql[offset] not in "\r\n":
                masked[offset] = " "
        if sql[start] == "`":
            masked[start] = masked[index - 1] = "`"
    return "".join(masked)


def _outer_ddl_mask(sql: str) -> str:
    """Expose outer DDL clauses only, excluding column and property lists from replacement."""
    masked = list(_ddl_code_mask(sql))
    depth = 0
    for index, char in enumerate(masked):
        if char == "(":
            depth += 1
        elif char == ")":
            depth -= 1
            if depth < 0:
                raise RecommendationError("base_table_ddl contains unbalanced parentheses")
        elif depth:
            masked[index] = " "
    if depth:
        raise RecommendationError("base_table_ddl contains unbalanced parentheses")
    return "".join(masked)


def _split_create_table(ddl: str) -> tuple[str, str]:
    """Return the declared table name and remaining raw DDL; reject a second statement."""
    code = _ddl_code_mask(ddl)
    terminators = list(re.finditer(";", code))
    if terminators:
        if len(terminators) != 1 or code[terminators[0].end() :].strip():
            raise RecommendationError("base_table_ddl must contain exactly one CREATE TABLE statement")
        end = terminators[0].start()
        ddl = ddl[:end] + ddl[end + 1 :]
        code = code[:end] + code[end + 1 :]
    header = CREATE_TABLE_HEADER.match(code)
    if not header:
        raise RecommendationError("base_table_ddl must be a CREATE TABLE statement")
    rest = ddl[header.end() :]
    name = TABLE_NAME.match(rest)
    if not name:
        raise RecommendationError("base_table_ddl is missing a table name")
    body = rest[name.end() :]
    if not _ddl_code_mask(body).lstrip().startswith("("):
        raise RecommendationError("base_table_ddl must contain an explicit column definition")
    _outer_ddl_mask(body)
    return name.group(0), body


def _base_column_projection(ddl: str) -> str:
    """Read the first CREATE TABLE column list, preserving ordinary column order and quoting."""
    _, body = _split_create_table(ddl)
    code = _ddl_code_mask(body)
    start = code.index("(") + 1
    depth = 1
    type_depth = 0
    columns: list[str] = []
    column_name = re.compile(r"`(?:``|[^`])+`|[A-Za-z_][A-Za-z0-9_]*")
    for index in range(start, len(code)):
        char = code[index]
        if char == "(":
            depth += 1
        elif char == ")":
            depth -= 1
        elif char == "<":
            type_depth += 1
        elif char == ">":
            type_depth -= 1
        # Commas inside VECTOR/DECIMAL parentheses or STRUCT/MAP angle brackets do not separate columns.
        if depth == 0 or (char == "," and depth == 1 and type_depth == 0):
            segment = code[start:index]
            offset = start + len(segment) - len(segment.lstrip())
            name = column_name.match(body, offset)
            if name is None or not code[name.end():index].strip() or type_depth != 0:
                raise RecommendationError("cannot derive data columns from base_table_ddl")
            columns.append(name.group(0))
            if depth == 0:
                return ", ".join(columns)
            start = index + 1
    raise RecommendationError("cannot derive data columns from base_table_ddl")


def _declares_table_property(ddl: str, name: str, value: str) -> bool:
    pattern = (
        rf"(?is)(?P<key_quote>['\"]){re.escape(name)}(?P=key_quote)\s*=\s*"
        rf"(?P<value_quote>['\"]){re.escape(value)}(?P=value_quote)\s*(?=[,\)]|$)"
    )
    code = _ddl_code_mask(ddl)
    for properties in re.finditer(r"(?is)\bTBLPROPERTIES\s*\(", _outer_ddl_mask(ddl)):
        end = code.find(")", properties.end())
        for match in re.finditer(pattern, ddl[properties.end() : end]):
            assignment = ddl.find("=", properties.end() + match.start())
            if code[assignment] == "=":
                return True
    return False


def _strip_system_clustering(ddl: str) -> str:
    """Independently remove RANGE/SORTED clauses using only __row_id; preserve other columns."""
    outer = _outer_ddl_mask(ddl)
    removed = False
    for match in reversed(list(SYSTEM_CLUSTERING_CLAUSE.finditer(ddl))):
        if not outer[match.start() : match.start() + 5].strip():
            continue
        columns = match.group("columns").split(",")
        if all(SYSTEM_CLUSTERING_COLUMN.fullmatch(column) for column in columns):
            ddl = ddl[:match.start()] + ddl[match.end() :]
            removed = True
    outer = _outer_ddl_mask(ddl)
    if removed and not CLUSTERING_KEYWORD.search(outer):
        # Remove orphaned bucketing after both clustering and sorting have been removed.
        for match in reversed(list(BUCKETS_CLAUSE.finditer(outer))):
            ddl = ddl[:match.start()] + ddl[match.end() :]
    return ddl


def _declared_bucket_count(ddl: str) -> int | None:
    """Return the user-declared bucket count that survives system-clustering cleanup."""
    outer = _outer_ddl_mask(_strip_system_clustering(ddl))
    counts = [int(match.group(1)) for match in BUCKETS_CLAUSE.finditer(outer)]
    return counts[0] if counts else None


def _validate_base_ddl(
    base_ddl: str, base_table: str, base_partition: str | None
) -> None:
    """Validate base DDL for complete cloning followed by vector index creation."""
    if not isinstance(base_ddl, str) or not base_ddl.strip():
        raise RecommendationError(
            "base_table_ddl is required to derive the shadow table format"
        )
    declared, body = _split_create_table(base_ddl)
    declared_parts = declared.replace("`", "").lower().split(".")
    base_parts = base_table.lower().split(".")
    shared = min(len(declared_parts), len(base_parts))
    if declared_parts[-shared:] != base_parts[-shared:]:
        raise RecommendationError(
            "base_table_ddl declares a different table than user_input.base_table"
        )
    outer = _outer_ddl_mask(_strip_system_clustering(body))
    if not re.search(r"(?is)\bSTORED\s+AS\b", outer) or not re.search(
        r"(?is)\bTBLPROPERTIES\s*\(", outer
    ):
        raise RecommendationError(
            "base_table_ddl is incomplete: obtain the full SHOW CREATE TABLE result; "
            "missing properties do not prove the base table is not a Delta Table"
        )
    if not _declares_table_property(base_ddl, "transactional", "true"):
        raise RecommendationError("base_table_ddl must declare 'transactional'='true'")
    if not _declares_table_property(base_ddl, "table.format.version", "2"):
        raise RecommendationError(
            "base_table_ddl must declare 'table.format.version'='2'"
        )
    if PARTITIONED_BY.search(outer) and not base_partition:
        raise RecommendationError(
            "base table is partitioned; base_partition is required to load the shadow table"
        )
    if not PARTITIONED_BY.search(outer) and base_partition:
        # A partition predicate on a non-partitioned table would render PARTITION (...) clauses
        # that cannot execute, so the combination is rejected instead of drafted.
        raise RecommendationError(
            "base table is not partitioned; base_partition must be null"
        )


def _shadow_ddl(base_ddl: str, shadow_table: str) -> str:
    """Reuse the base DDL, replacing the table name and setting LIFECYCLE to one day.

    Preserve column definitions, STORED AS, TBLPROPERTIES and partitions so the shadow
    retains the base structure, format and table type. Drop IF NOT EXISTS to prevent reuse.
    """
    _, body = _split_create_table(base_ddl)
    body = _strip_system_clustering(body)
    lifecycle = list(LIFECYCLE_CLAUSE.finditer(_outer_ddl_mask(body)))
    if len(lifecycle) > 1:
        raise RecommendationError("base_table_ddl contains multiple LIFECYCLE clauses")
    if lifecycle:
        clause = lifecycle[0]
        body = body[:clause.start()] + "LIFECYCLE 1" + body[clause.end() :]
    else:
        body = body.rstrip() + "\nLIFECYCLE 1"
    if body.startswith("("):
        body = f" {body}"
    body = body.rstrip()
    terminator = "\n;" if len(_ddl_code_mask(body).rstrip()) < len(body) else ";"
    create = re.search(r"(?is)\bCREATE\s+TABLE\b", _ddl_code_mask(base_ddl))
    prefix = base_ddl[:create.start()]
    return f"{prefix}CREATE TABLE {shadow_table}{body}{terminator}"


def _graph_parameters(
    user_input: UserInput, probe: DataProbe
) -> GraphFormulaResult:
    """Compute HGraph parameters continuously from scale, dimension, target recall and topK.

    These initial formulas come from a standalone autotune prototype, with strict input
    validation and hard parameter constraints retained in this skill. They provide starting
    values before measurement, not optimal parameters or a recall guarantee.

    1. max_degree: estimate the maximum neighbors retained per graph node.

       intrinsic_dim ~= sqrt(dim)
       scale_factor = max(1, log10(N) / 5)
       max_degree = round_to_4(clamp(16, 64,
                                      2 * intrinsic_dim / scale_factor))

       - sqrt(dim): raw dimension often exceeds intrinsic dimension. Scaling degree directly
         with dim would rapidly grow the index; sqrt(dim) is a gentler, unvalidated proxy.
       - Scale factor: larger datasets may have denser local neighborhoods without requiring
         proportionally more edges per node, so log10(N) makes only a gradual adjustment.
       - Clamp to [16, 64] to avoid sparse graphs that are hard to navigate and dense graphs
         with excessive build, storage and search costs. Multiples of four keep a stable step.
       - High raw dimension does not imply high intrinsic dimension. Distance distributions,
         duplicates and manifold structure are not measured; confidence stays low and any
         validated configuration requires benchmark calibration.

    2. ef_construction: estimate candidate search breadth during graph construction.

       efc_base = floor(256 * log10(N) / 5)
       recall_factor = 1 + 4 * (target_recall - 0.9)
       efc_formula = max(256, floor(efc_base * recall_factor), max_degree)

       - log10(N) approximates graph-search growth as logarithmic rather than linear.
       - At N=100K, log10(N)=5 and the baseline breadth is about 256.
       - Recall targets 0.90/0.95/0.99/1.00 give factors 1.00/1.20/1.36/1.40.
       - These are heuristic coefficients. target_recall adjusts the starting breadth;
         it does not establish that measured recall meets the target.

    3. ef_search: estimate the number of candidates explored at query time.

       redundancy = 1 + 0.5 * log10(N) / max(1, sqrt(dim))
       ef_search = max(topK, floor(topK * redundancy))

       - topK is a hard lower bound to allow enough results to be returned.
       - Larger datasets imply longer graph paths, so the formula adds search redundancy.
       - Higher dimension reduces extra redundancy, assuming less discriminative distances
         and diminishing returns from larger candidate sets. This also needs benchmarking.

    4. Integrated hard constraints.

       The prototype capped ef_search at ef_construction, potentially violating
       ef_search >= topK for large topK. Preserve the search floor and raise build breadth:

       ef_construction = max(efc_formula, max_degree, ef_search)

       This preserves ef_search >= topK, ef_construction >= ef_search and
       ef_construction >= max_degree.
    """

    rows = probe.base_rows
    dim = probe.dim
    log10_rows = math.log10(rows)
    intrinsic_dim_estimate = math.sqrt(dim)

    # Degree grows with sqrt(dim), moderated logarithmically above 100K rows.
    scale_factor = max(1.0, log10_rows / 5.0)
    max_degree_raw = intrinsic_dim_estimate * 2.0 / scale_factor
    max_degree = max(16, min(64, int(round(max_degree_raw / 4.0) * 4)))

    # Use N=100K and ef_construction~=256 as the baseline, then adjust for target recall.
    ef_construction_base = int(256 * log10_rows / 5.0)
    recall_factor = 1.0 + 4.0 * (user_input.target_recall - 0.9)
    ef_construction_formula = max(
        256,
        int(ef_construction_base * recall_factor),
        max_degree,
    )

    # Bound search breadth by topK; increase redundancy with scale and reduce it with sqrt(dim).
    search_redundancy = (
        1.0 + 0.5 * log10_rows / max(1.0, intrinsic_dim_estimate)
    )
    ef_search_formula = max(
        user_input.topK,
        int(user_input.topK * search_redundancy),
    )

    # Preserve the Skill's hard constraints. The source prototype capped
    # ef_search at ef_construction, which could violate ef_search >= topK for a
    # large topK. Raise construction breadth instead of truncating search.
    ef_search = ef_search_formula
    ef_construction = max(
        ef_construction_formula,
        max_degree,
        ef_search,
    )
    return GraphFormulaResult(
        max_degree=max_degree,
        ef_construction=ef_construction,
        ef_search=ef_search,
        log10_rows=log10_rows,
        intrinsic_dim_estimate=intrinsic_dim_estimate,
        scale_factor=scale_factor,
        recall_factor=recall_factor,
        search_redundancy=search_redundancy,
        ef_construction_formula=ef_construction_formula,
        ef_search_formula=ef_search_formula,
    )


def _capacity_and_resources(
    user_input: UserInput, probe: DataProbe, calibration: Calibration
) -> dict[str, Any]:
    """Compute the model's capacity floor and initial resource settings.

    Capacity model:

      row_bytes = dim * 2 + graph_bytes_per_row
      safe_rows = floor(server_mem_budget * safety_factor / row_bytes)
      shards_min = ceil(base_rows / safe_rows)

    - `dim * 2` assumes fp16 base vectors with two bytes per component.
    - `graph_bytes_per_row=100` and `server_mem_budget=1280 MiB` are historical estimates,
      not measured constants across datasets. Edge memory does not vary with max_degree.
    - `safety_factor=0.70` reserves 30% for runtime objects, fragmentation and temporary work.
    - Use only the capacity floor for shards. HGraph hash sharding cannot route queries to
      a subset; every query fans out to every shard. Do not add shards for search parallelism.

    Bucketing model:

      table_buckets = shards
      bucket_num_per_index_file = ceil(table_buckets / shards) = 1

    This is the model default only. A base table that declares its own
    `INTO N BUCKETS` keeps N in the shadow DDL, so the caller replaces `table_buckets`
    and `bucket_num_per_index_file` with values derived from that declaration; otherwise
    the rendered `INSERT ... DISTRIBUTE BY` and `SET odps.stage.reducer.num` would
    disagree with the shadow table's own bucketing.

    Without trusted build-time calibration, record `max_build_minutes` without using it
    to change bucket counts or promise a build SLA.

    Initial resource formulas:

      query_planCpu = 50 * max(1, floor(shards / 2))
      query_planMem = 3072 * max(1, floor(shards / 4)) MiB
      handler_thread_count = max(1, ceil(shards / 4))
      server_instances = shards

    These are initial resource suggestions, not quota facts. Compute `quota_ok` only when
    the user explicitly supplies `single_job_quota` in matching units.
    """
    row_bytes = probe.dim * 2 + calibration.graph_bytes_per_row
    safe_rows = math.floor(
        calibration.server_mem_budget_mb
        * 1024
        * 1024
        * calibration.safety_factor
        / row_bytes
    )
    shards_min = max(1, math.ceil(probe.base_rows / safe_rows))
    shards = shards_min
    table_buckets = shards
    bucket_num_per_index_file = max(1, math.ceil(table_buckets / shards))
    query_plan_cpu = 50 * max(1, shards // 2)
    handler_thread_count = max(1, math.ceil(shards / 4))
    query_plan_mem = calibration.query_plan_mem_mb * max(1, shards // 4)
    query_units = math.ceil(query_plan_cpu / 100)
    server_units = shards * math.ceil(calibration.server_plan_cpu / 100)
    peak_units = query_units + server_units
    quota_ok = (
        None
        if user_input.single_job_quota is None
        else peak_units <= user_input.single_job_quota
    )
    return {
        "row_bytes": row_bytes,
        "safe_rows": safe_rows,
        "shards_min": shards_min,
        "shards": shards,
        "table_buckets": table_buckets,
        "bucket_num_per_index_file": bucket_num_per_index_file,
        "build_cores": calibration.build_cores,
        "query_planCpu": query_plan_cpu,
        "query_planMem": query_plan_mem,
        "handler_thread_count": handler_thread_count,
        "server_planCpu": calibration.server_plan_cpu,
        "server_instances": shards,
        "query_units": query_units,
        "server_units": server_units,
        "peak_units": peak_units,
        "single_job_quota": user_input.single_job_quota,
        "quota_ok": quota_ok,
        "max_build_minutes": user_input.max_build_minutes,
        "build_sla_evaluated": False,
    }


def _sql_draft(
    user_input: UserInput,
    draft_context: DraftContext,
    resources: dict[str, Any],
    max_degree: int,
    ef_construction: int,
    ef_search: int,
) -> dict[str, str]:
    shadow_table = draft_context.shadow_table
    index_name = draft_context.index_name
    base_where = _partition_where(user_input.base_partition)
    base_partition_clause = _partition_clause(user_input.base_partition)
    base_projection = (
        _base_column_projection(user_input.base_table_ddl) if base_partition_clause else "*"
    )
    query_where = _partition_where(user_input.query_partition)
    search_distance_token = {
        "l2": "EUCLIDEAN",
        "cosine": "COSINE",
        "dot_product": "DOT_PRODUCT",
    }[user_input.canonical_distance]
    index_distance_token = {
        "l2": "euclidean",
        "cosine": "cosine",
        "dot_product": "dot_product",
    }[user_input.canonical_distance]
    build_params = json.dumps(
        {
            "max_degree": max_degree,
            "ef_construction": ef_construction,
            "base_quantization_type": "fp16",
            "precise_quantization_type": "fp32",
            "use_reorder": False,
        },
        separators=(",", ":"),
    )
    return {
        "create_shadow": "\n".join(
            [
                "SET odps.sql.type.system.odps2=true;",
                "SET odps.sql.type.vector.enable=true;",
                _shadow_ddl(user_input.base_table_ddl, shadow_table),
            ]
        ),
        "load_shadow": "\n".join(
            [
                "SET odps.sql.enable.relative.bucket.id.for.append.delta.table=true;",
                f"SET odps.stage.reducer.num={resources['table_buckets']};",
                f"INSERT OVERWRITE TABLE {shadow_table}{base_partition_clause}",
                f"SELECT {base_projection} FROM {user_input.base_table}{base_where}",
                f"DISTRIBUTE BY {user_input.base_id_col};",
            ]
        ),
        "create_index": "\n".join(
            [
                f"CREATE VECTOR INDEX {index_name} ON {shadow_table} ({user_input.base_vector_col})",
                "IDXPROPERTIES (",
                "  'algorithm'='hgraph',",
                f"  'distance_type'='{index_distance_token}',",
                f"  'bucket_num_per_index_file'='{resources['bucket_num_per_index_file']}',",
                f"  'build_params'='{build_params}'",
                ");",
            ]
        ),
        "rebuild_index": "\n".join(
            [
                f"SET odps.sql.vector.index.build.cores={resources['build_cores']};",
                f"ALTER TABLE {shadow_table}{base_partition_clause} REBUILD INDEX {index_name};",
            ]
        ),
        "search": "\n".join(
            [
                "SET odps.sql.type.system.odps2=true;",
                "SET odps.sql.type.vector.enable=true;",
                f"SELECT _base.{user_input.base_id_col}, _query.{user_input.query_id_col}, distance",
                "FROM VECTOR_SEARCH(",
                f"  (SELECT {user_input.base_id_col}, {user_input.base_vector_col} FROM {shadow_table}{base_where}),",
                f"  {user_input.base_vector_col},",
                f"  (SELECT {user_input.query_id_col}, {user_input.query_vector_col} FROM {user_input.query_table}{query_where}),",
                f"  {user_input.query_vector_col},",
                f"  {user_input.topK},",
                f"  {search_distance_token},",
                f"  '{{\"ef_search\":{ef_search}}}'",
                ");",
            ]
        ),
        "cleanup": f"DROP TABLE IF EXISTS {shadow_table};",
    }


def recommend(request: dict[str, Any]) -> dict[str, Any]:
    if not isinstance(request, dict):
        raise RecommendationError("request must be a JSON object")
    user_input = UserInput.from_dict(request.get("user_input", {}))
    draft_context = DraftContext.from_dict(request.get("draft_context", {}), user_input)
    probe = DataProbe.from_dict(request.get("data_probe", {}))
    calibration = Calibration()
    graph = _graph_parameters(user_input, probe)
    resources = _capacity_and_resources(user_input, probe, calibration)
    declared_buckets = _declared_bucket_count(user_input.base_table_ddl)
    if declared_buckets is None:
        resources["table_buckets_source"] = "shards"
    else:
        # The shadow DDL keeps the base table's own bucketing, so the load SQL and the
        # index-file packing both follow that bucket count instead of the model default.
        resources["table_buckets"] = declared_buckets
        resources["table_buckets_source"] = "base_table_ddl"
        resources["bucket_num_per_index_file"] = max(
            1, math.ceil(declared_buckets / resources["shards"])
        )
    warnings = [
        "Graph parameters are formula-derived starting points, not measured optimal values.",
        "Raw vector dimension is only a proxy for intrinsic dimension and requires benchmark calibration.",
        "Capacity constants are provisional and must be recalibrated after a measured build.",
    ]
    if probe.query_rows is None:
        warnings.append("query_rows is unknown; total retrieval work is not estimated.")
    if user_input.single_job_quota is None:
        warnings.append("single_job_quota is unknown; quota_ok is not evaluated.")
    if user_input.max_build_minutes is not None:
        warnings.append(
            "max_build_minutes is reported only; V1 has no calibrated build-SLA model."
        )
    if declared_buckets is not None and declared_buckets != resources["shards"]:
        warnings.append(
            "The base table keeps its user-defined bucketing: the shadow uses "
            f"{declared_buckets} buckets while the capacity model suggests "
            f"{resources['shards']} shards, so bucket_num_per_index_file follows the DDL."
        )
    confidence = "low"
    canonical_request = json.dumps(request, sort_keys=True, separators=(",", ":"))
    normalized_input = asdict(user_input)
    normalized_input.pop("base_table_ddl", None)
    normalized_input["base_table_ddl_sha256"] = hashlib.sha256(
        user_input.base_table_ddl.encode("utf-8")
    ).hexdigest()
    normalized_input["distance_type"] = user_input.canonical_distance
    return {
        "engine": {
            "name": ENGINE_NAME,
            "version": ENGINE_VERSION,
            "input_digest": hashlib.sha256(canonical_request.encode("utf-8")).hexdigest(),
        },
        "normalized_input": normalized_input,
        "draft_context": asdict(draft_context),
        "data_probe": asdict(probe),
        "recommendation": {
            "algorithm": "hgraph",
            "shards": resources["shards"],
            "table_buckets": resources["table_buckets"],
            "bucket_num_per_index_file": resources["bucket_num_per_index_file"],
            "max_degree": graph.max_degree,
            "ef_construction": graph.ef_construction,
            "ef_search": graph.ef_search,
            "base_quantization_type": "fp16",
            "precise_quantization_type": "fp32",
            "use_reorder": False,
        },
        "resources": resources,
        "resource_assumptions": asdict(calibration),
        "parameter_model": {
            "kind": "continuous_formula_v1",
            "source": "bundled_formula",
            **asdict(graph),
        },
        "confidence": confidence,
        "warnings": warnings,
        "sql_draft": _sql_draft(
            user_input,
            draft_context,
            resources,
            graph.max_degree,
            graph.ef_construction,
            graph.ef_search,
        ),
    }
