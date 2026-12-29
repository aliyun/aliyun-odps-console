"""Analyze MaxCompute SQL and enforce its read/write execution policy."""

from __future__ import annotations

import re
from typing import Any

from ..exceptions import FeatureUnavailableError, ValidationError, WriteOperationRequiresForceError

SQL_COMMENT_RE = re.compile(r"/\*.*?\*/|--[^\n]*", re.DOTALL)


_CODE_BLOCK_START_RE = re.compile(r"(?i)#CODE\b")


_CODE_BLOCK_END_RE = re.compile(r"(?i)#END\s+CODE\b")


TABLE_NAME_RE = re.compile(
    r"(?i)\b(?:from|join|into|update|table)\s+([a-zA-Z0-9_][\w.]*)"
)


WRITE_OPERATIONS = frozenset({
    "INSERT", "UPDATE", "DELETE", "MERGE", "UPSERT", "REPLACE",
    "CREATE", "DROP", "ALTER", "RENAME", "TRUNCATE", "CLONE", "RESTORE",
    "KILL", "ALIAS", "MSCK", "UNLOAD",
    "GRANT", "REVOKE",
    "ANALYZE", "OPTIMIZE", "COMPACT", "VACUUM",
    "USE", "ADD", "REMOVE", "PURGE", "INSTALL", "UNINSTALL", "LOAD",
})


RESULT_OPERATIONS = frozenset({"SELECT", "SHOW", "DESC", "DESCRIBE", "EXPLAIN"})


_CONTROL_FLOW_OPERATIONS = frozenset({
    "BEGIN", "DO", "ELSE", "ELSEIF", "END", "FOR", "IF", "LOOP", "THEN", "WHILE",
})


_SCRIPT_OPERATION = "SCRIPT"


def _sql_raw_literal_end(sql: str, index: int) -> int | None:
    """Return the index after a MaxCompute raw literal starting at *index*.

    MaxCompute accepts both ``R\"(...)\"`` and ``R'(...)'`` (with a
    case-insensitive ``R``). Quotes and semicolons inside the parentheses are
    literal content; only ``)`` followed by the opening quote terminates the
    value. An unterminated raw literal consumes the remainder so the local
    scanners cannot reinterpret its contents as executable SQL.
    """
    if index + 2 >= len(sql) or sql[index] not in {"R", "r"}:
        return None
    if index > 0 and (sql[index - 1].isalnum() or sql[index - 1] in {"_", "$"}):
        return None
    quote = sql[index + 1]
    if quote not in {"'", '"'} or sql[index + 2] != "(":
        return None
    end = sql.find(")" + quote, index + 3)
    return len(sql) if end == -1 else end + 2


def _strip_sql_comments(sql: str) -> str:
    """Remove SQL comments without altering quoted literals or identifiers."""
    output: list[str] = []
    quote: str | None = None
    index = 0
    while index < len(sql):
        char = sql[index]
        next_char = sql[index + 1] if index + 1 < len(sql) else ""
        if quote is not None:
            output.append(char)
            if char == "\\" and index + 1 < len(sql):
                output.append(next_char)
                index += 2
                continue
            if char == quote:
                if next_char == quote:
                    output.append(next_char)
                    index += 2
                    continue
                quote = None
            index += 1
            continue
        raw_end = _sql_raw_literal_end(sql, index)
        if raw_end is not None:
            output.append(sql[index:raw_end])
            index = raw_end
            continue
        if char in {"'", '"', "`"}:
            quote = char
            output.append(char)
            index += 1
            continue
        if char == "-" and next_char == "-":
            end = sql.find("\n", index + 2)
            index = len(sql) if end == -1 else end + 1
            output.append(" ")
            continue
        if char == "/" and next_char == "*":
            end = sql.find("*/", index + 2)
            index = len(sql) if end == -1 else end + 2
            output.append(" ")
            continue
        output.append(char)
        index += 1
    return "".join(output)


def normalize_sql(sql: str) -> str:
    return " ".join(_strip_sql_comments(sql).strip().split())


def detect_operation(sql: str) -> str:
    normalized = normalize_sql(sql)
    match = re.match(r"(?i)^([a-z]+)", normalized)
    return match.group(1).upper() if match else "UNKNOWN"


def split_sql_statements(sql: str) -> list[str]:
    """Split top-level statements without treating quoted semicolons as separators."""
    statements: list[str] = []
    current: list[str] = []
    quote: str | None = None
    in_code_block = False
    compound_create = bool(re.match(
        r"(?is)^\s*CREATE\s+(?:OR\s+REPLACE\s+)?(?:VIEW|SQL\s+FUNCTION)\b",
        normalize_sql(sql),
    ))
    saw_compound_as = False
    compound_stack: list[str] = []
    compound_finished = False
    index = 0

    while index < len(sql):
        char = sql[index]
        next_char = sql[index + 1] if index + 1 < len(sql) else ""

        if in_code_block:
            end_match = _CODE_BLOCK_END_RE.match(sql, index)
            if end_match is not None:
                current.append(sql[index:end_match.end()])
                index = end_match.end()
                in_code_block = False
            else:
                current.append(char)
                index += 1
            continue

        if quote is not None:
            current.append(char)
            if char == "\\" and index + 1 < len(sql):
                current.append(next_char)
                index += 2
                continue
            if char == quote:
                if next_char == quote:
                    current.append(next_char)
                    index += 2
                    continue
                quote = None
            index += 1
            continue

        raw_end = _sql_raw_literal_end(sql, index)
        if raw_end is not None:
            current.append(sql[index:raw_end])
            index = raw_end
            continue
        if char in {"'", '"', "`"}:
            quote = char
            current.append(char)
            index += 1
            continue
        code_match = _CODE_BLOCK_START_RE.match(sql, index)
        if code_match is not None:
            current.append(sql[index:code_match.end()])
            index = code_match.end()
            in_code_block = True
            continue
        if char == "-" and next_char == "-":
            end = sql.find("\n", index + 2)
            if end == -1:
                current.append(sql[index:])
                index = len(sql)
            else:
                current.append(sql[index:end + 1])
                index = end + 1
            continue
        if char == "/" and next_char == "*":
            end = sql.find("*/", index + 2)
            if end == -1:
                current.append(sql[index:])
                index = len(sql)
            else:
                current.append(sql[index:end + 2])
                index = end + 2
            continue
        if char.isalpha() or char == "_":
            end = index + 1
            while end < len(sql) and (sql[end].isalnum() or sql[end] in {"_", "$"}):
                end += 1
            word = sql[index:end].upper()
            current.append(sql[index:end])
            if compound_create and not compound_finished:
                if not compound_stack:
                    if word == "AS":
                        saw_compound_as = True
                    elif saw_compound_as and word == "BEGIN":
                        compound_stack.append("BEGIN")
                else:
                    if word in {"BEGIN", "CASE"}:
                        compound_stack.append(word)
                    elif word == "END":
                        compound_stack.pop()
                        if not compound_stack:
                            compound_finished = True
            index = end
            continue
        if char == ";":
            if compound_stack:
                current.append(char)
                index += 1
                continue
            statement = "".join(current).strip()
            if normalize_sql(statement):
                statements.append(statement)
            current = []
            index += 1
            continue

        current.append(char)
        index += 1

    statement = "".join(current).strip()
    if normalize_sql(statement):
        statements.append(statement)
    return statements


def _is_compound_create_sql(sql: str) -> bool:
    """Whether SQL is one permanent view/function DDL with an AS BEGIN body."""
    visible = _unquoted_sql_text(sql)
    return bool(re.match(
        r"(?is)^\s*CREATE\s+"
        r"(?:(?:OR\s+REPLACE\s+)?VIEW|SQL\s+FUNCTION)\b"
        r".*\bAS\s+BEGIN\b.*\bEND\s*;?\s*$",
        visible,
    ))


def statement_operations(sql: str) -> list[str]:
    """Return operations for each statement after removing leading ``SET`` hints."""
    return [detect_operation(statement) for statement in sql_statements(sql)]


def sql_statements(sql: str) -> list[str]:
    """Return executable statements after removing leading ``SET`` hints."""
    from .settings import SettingParser

    parsed = SettingParser.parse(sql)
    candidate = parsed.remaining_query.strip() if not parsed.errors else sql.strip()
    return split_sql_statements(candidate)


def sql_keyword_tokens(sql: str) -> list[str]:
    """Return unquoted SQL keywords, excluding comments and literal contents."""
    return [
        token.upper()
        for token in re.findall(r"[A-Za-z_][A-Za-z0-9_]*", _unquoted_sql_text(sql))
    ]


def _unquoted_sql_text(
    sql: str,
    *,
    quoted_placeholder: str = " ",
) -> str:
    """Blank quoted and commented content while retaining SQL operators."""
    visible: list[str] = []
    quote: str | None = None
    index = 0
    while index < len(sql):
        char = sql[index]
        next_char = sql[index + 1] if index + 1 < len(sql) else ""
        if quote is not None:
            if char == "\\" and index + 1 < len(sql):
                index += 2
                continue
            if char == quote:
                if next_char == quote:
                    index += 2
                    continue
                quote = None
            index += 1
            continue
        raw_end = _sql_raw_literal_end(sql, index)
        if raw_end is not None:
            visible.append(quoted_placeholder)
            index = raw_end
            continue
        if char in {"'", '"', "`"}:
            quote = char
            visible.append(quoted_placeholder)
            index += 1
            continue
        if char == "-" and next_char == "-":
            end = sql.find("\n", index + 2)
            index = len(sql) if end == -1 else end + 1
            visible.append(" ")
            continue
        if char == "/" and next_char == "*":
            end = sql.find("*/", index + 2)
            index = len(sql) if end == -1 else end + 2
            visible.append(" ")
            continue
        visible.append(char)
        index += 1
    return "".join(visible)


def _sql_lex_tokens(sql: str) -> list[tuple[str, int]]:
    """Return unquoted words and grouping symbols paired with nesting depth.

    This is intentionally a small lexer rather than a SQL parser. It lets the
    safety gate distinguish executable operation positions from identifiers or
    UDF names such as ``load(...)`` without importing PyODPS on local commands.
    """
    tokens: list[tuple[str, int]] = []
    depth = 0
    index = 0
    while index < len(sql):
        char = sql[index]
        next_char = sql[index + 1] if index + 1 < len(sql) else ""

        raw_end = _sql_raw_literal_end(sql, index)
        if raw_end is not None:
            tokens.append(("<QUOTED>", depth))
            index = raw_end
            continue
        if char in {"'", '"', "`"}:
            quote = char
            index += 1
            while index < len(sql):
                current = sql[index]
                following = sql[index + 1] if index + 1 < len(sql) else ""
                if current == "\\" and index + 1 < len(sql):
                    index += 2
                    continue
                if current == quote:
                    if following == quote:
                        index += 2
                        continue
                    index += 1
                    break
                index += 1
            tokens.append(("<QUOTED>", depth))
            continue
        if char == "-" and next_char == "-":
            end = sql.find("\n", index + 2)
            index = len(sql) if end == -1 else end + 1
            continue
        if char == "/" and next_char == "*":
            end = sql.find("*/", index + 2)
            index = len(sql) if end == -1 else end + 2
            continue
        if char.isalpha() or char == "_":
            end = index + 1
            while end < len(sql) and (sql[end].isalnum() or sql[end] in {"_", "$"}):
                end += 1
            tokens.append((sql[index:end].upper(), depth))
            index = end
            continue
        if char == "(":
            tokens.append((char, depth))
            depth += 1
            index += 1
            continue
        if char == ")":
            depth = max(0, depth - 1)
            tokens.append((char, depth))
            index += 1
            continue
        if char in {",", "=", "@"}:
            tokens.append((char, depth))
            index += 1
            continue
        if char == ":" and next_char == "=":
            tokens.append((":=", depth))
            index += 2
            continue
        index += 1
    return tokens


def _skip_token_group(tokens: list[tuple[str, int]], index: int) -> int | None:
    """Return the index after a parenthesized token group, or ``None``."""
    if index >= len(tokens) or tokens[index][0] != "(":
        return None
    group_depth = tokens[index][1]
    for current in range(index + 1, len(tokens)):
        if tokens[current] == (")", group_depth):
            return current + 1
    return None


def _with_main_operation_index(
    tokens: list[tuple[str, int]],
    start: int,
) -> int | None:
    """Return the token index of the operation after a well-formed WITH clause."""
    base_depth = tokens[start][1]
    index = start + 1
    if index < len(tokens) and tokens[index] == ("RECURSIVE", base_depth):
        index += 1

    while index < len(tokens):
        # CTE name (quoted or unquoted).
        if tokens[index][1] != base_depth or tokens[index][0] in {"(", ")", ","}:
            return None
        index += 1

        # Optional CTE column list.
        if index < len(tokens) and tokens[index] == ("(", base_depth):
            index = _skip_token_group(tokens, index) or len(tokens)

        if index >= len(tokens) or tokens[index] != ("AS", base_depth):
            return None
        index += 1
        if index < len(tokens) and tokens[index] == ("NOT", base_depth):
            index += 1
        if index < len(tokens) and tokens[index] == ("MATERIALIZED", base_depth):
            index += 1
        if index >= len(tokens) or tokens[index] != ("(", base_depth):
            return None
        index = _skip_token_group(tokens, index) or len(tokens)

        if index < len(tokens) and tokens[index] == (",", base_depth):
            index += 1
            continue
        break

    while index < len(tokens) and tokens[index][1] != base_depth:
        index += 1
    if index >= len(tokens):
        return None
    operation = tokens[index][0]
    if operation == "WITH":
        return _with_main_operation_index(tokens, index)
    if operation == "FROM" or operation in RESULT_OPERATIONS or operation in WRITE_OPERATIONS:
        return index
    return None


def _multi_insert_operations(
    tokens: list[tuple[str, int]],
    *,
    base_depth: int,
) -> list[str]:
    """Find operation-shaped INSERT clauses in a MaxCompute multi-insert."""
    operations: list[str] = []
    for index, (token, depth) in enumerate(tokens):
        if token != "INSERT" or depth != base_depth:
            continue
        for following, following_depth in tokens[index + 1:]:
            if following_depth != base_depth:
                continue
            if following in {"INTO", "OVERWRITE"}:
                operations.append("INSERT")
            break
    return operations


def _operation_at(
    tokens: list[tuple[str, int]],
    index: int,
) -> list[str]:
    """Classify an operation token only when it appears at an execution boundary."""
    operation, base_depth = tokens[index]
    if operation == "@":
        # Script variables are job-local. Both declarations and assignments
        # are resultless even when an assignment's right side is SELECT.
        return [_SCRIPT_OPERATION]
    if operation == "FUNCTION":
        # Temporary SQL UDF declaration. Permanent functions start with
        # CREATE and are classified as a write before reaching this branch.
        return [_SCRIPT_OPERATION]
    if operation == "CREATE":
        outer_words = [
            token
            for token, depth in tokens[index:]
            if depth == base_depth and token not in {"(", ")", ",", "="}
        ]
        suffix = outer_words[1:]
        if suffix[:2] == ["TEMPORARY", "FUNCTION"] or suffix[:4] == [
            "OR", "REPLACE", "TEMPORARY", "FUNCTION",
        ]:
            # Code-embedded temporary functions exist only for this script and
            # are not persisted in MaxCompute metadata.
            return [_SCRIPT_OPERATION]
    if operation == "WITH":
        main_index = _with_main_operation_index(tokens, index)
        if main_index is None:
            return []
        main_operation, main_depth = tokens[main_index]
        if main_operation == "FROM":
            return _multi_insert_operations(
                tokens[main_index:],
                base_depth=main_depth,
            )
        return [main_operation]
    if operation == "FROM":
        return _multi_insert_operations(tokens[index:], base_depth=base_depth)
    if operation == "SETPROJECT":
        has_assignment = any(
            token == "=" and depth == base_depth
            for token, depth in tokens[index + 1:]
        )
        return [operation] if has_assignment else []
    if operation in RESULT_OPERATIONS or operation in WRITE_OPERATIONS:
        # A write-keyword UDF in a control condition is an identifier, not an
        # operation. Real statements such as LOAD DATA do not start with `(`.
        if (
            operation in WRITE_OPERATIONS
            and index + 1 < len(tokens)
            and tokens[index + 1] == ("(", base_depth)
        ):
            return []
        return [operation]
    return []


def _control_flow_operations(
    tokens: list[tuple[str, int]],
    start: int,
) -> list[str]:
    """Return the single command head owned by this script control statement.

    MaxCompute IF conditions are parenthesized and the branch body follows the
    closing parenthesis. Looking for THEN / ELSE across the whole statement is
    unsafe because a branch query may contain a SQL CASE expression using the
    same words.
    """
    base_depth = tokens[start][1]
    leading = tokens[start][0]
    index = start + 1

    if leading in {"IF", "ELSEIF", "FOR", "WHILE"}:
        condition_start = next(
            (
                current
                for current in range(index, len(tokens))
                if tokens[current] == ("(", base_depth)
            ),
            None,
        )
        if condition_start is not None:
            index = _skip_token_group(tokens, condition_start) or len(tokens)
        else:
            # Retain support for loop-like forms using an explicit DO / THEN,
            # while refusing to scan arbitrary condition identifiers as verbs.
            boundary = next(
                (
                    current
                    for current in range(index, len(tokens))
                    if tokens[current][1] == base_depth
                    and tokens[current][0] in {"DO", "THEN"}
                ),
                None,
            )
            if boundary is None:
                return []
            index = boundary + 1

    while index < len(tokens) and tokens[index][1] != base_depth:
        index += 1
    while (
        index < len(tokens)
        and tokens[index][1] == base_depth
        and tokens[index][0] in {"DO", "THEN"}
    ):
        index += 1
    if index >= len(tokens) or tokens[index][1] != base_depth:
        return []

    operation = tokens[index][0]
    if operation in _CONTROL_FLOW_OPERATIONS:
        return _control_flow_operations(tokens, index)
    return _operation_at(tokens, index)


def executable_operations(sql: str) -> list[str]:
    """Return executable result/write operations without treating identifiers as verbs."""
    operations: list[str] = []
    for statement in sql_statements(sql):
        tokens = _sql_lex_tokens(statement)
        if not tokens:
            continue
        leading = detect_operation(statement)
        if (
            leading in RESULT_OPERATIONS
            or leading in WRITE_OPERATIONS
            or leading in {"WITH", "FROM", "FUNCTION", "SETPROJECT"}
            or tokens[0][0] == "@"
        ):
            operations.extend(_operation_at(tokens, 0))
        elif leading in _CONTROL_FLOW_OPERATIONS:
            operations.extend(_control_flow_operations(tokens, 0))
    return operations


def _validate_sql_settings(settings: dict[str, str]) -> None:
    """Preserve the explicit schema boundary; MaxCompute validates hint keys and values."""
    for key, value in settings.items():
        if key.strip().lower() == "odps.default.schema":
            schema = value.strip()
            if len(schema) >= 2 and schema[0] in {"'", '"'} and schema[-1] == schema[0]:
                schema = schema[1:-1]
            if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", schema):
                raise ValidationError("odps.default.schema requires one schema identifier.")


def is_script_select_assignment(statement: str) -> bool:
    """Only a job-local @name := SELECT ... is a read, never an arbitrary @ command."""
    tokens = _sql_lex_tokens(statement)
    return (
        len(tokens) >= 4 and tokens[0] == ("@", 0)
        and re.fullmatch(r"[A-Z_][A-Z_0-9]*", tokens[1][0]) is not None
        and tokens[2:4] == [(":=", 0), ("SELECT", 0)]
        and ("INTO", 0) not in tokens
    )


def sql_requires_authorization(sql: str) -> bool:
    """One owner for read-vs-write classification across execution and receipts."""
    from .settings import SettingParser

    parsed = SettingParser.parse(sql)
    if parsed.errors or not parsed.remaining_query.strip():
        return True
    statements = split_sql_statements(parsed.remaining_query)
    if not statements:
        return True
    for statement in statements:
        operation = detect_operation(statement)
        if operation == "UNKNOWN" and len(statements) > 1 and is_script_select_assignment(statement):
            continue
        if operation in {"SELECT", "WITH"} and ("INTO", 0) in _sql_lex_tokens(statement):
            return True
        if operation in RESULT_OPERATIONS:
            continue
        operations = executable_operations(statement)
        if operation == "WITH" and operations and all(item in RESULT_OPERATIONS for item in operations):
            continue
        return True
    return False


def enforce_read_only_sql(sql: str, *, force: bool = False) -> None:
    """Require explicit authorization for SQL that is not proven read-only.

    The client recognizes read operations; every other operation requires
    ``force``. Once authorized, the whole script and its SET context are passed
    unchanged to MaxCompute for syntax validation and permission checks.
    """
    from .settings import SettingParser

    parsed = SettingParser.parse(sql)
    if parsed.errors:
        raise ValidationError(
            f"Invalid SET statement in SQL: {'; '.join(parsed.errors)}",
            suggestion="Check SET syntax: SET key=value; must end with semicolon.",
        )
    _validate_sql_settings(parsed.settings)
    remaining = parsed.remaining_query.strip()
    statements = split_sql_statements(remaining)
    if not statements:
        raise ValidationError(
            "SQL query is empty.",
            suggestion="Provide an executable SQL statement via inline text, --file, or --stdin.",
        )

    if force:
        if len(statements) > 1 and any(detect_operation(s) in {"USE", "SET"} for s in statements):
            raise ValidationError("Use one project and schema per script and put SET statements first.")
        if any(detect_operation(s) == "SETPROJECT" or "SETPROJECT" in executable_operations(s)
               for s in statements):
            raise FeatureUnavailableError(
                "SETPROJECT is a project property command, not an executable SQL task; "
                "MaxC cannot verify or apply it through query or job submission.",
                suggestion=(
                    "Use MaxCompute odpscmd or the project property API with explicit "
                    "authorization, and independently read back the project setting."
                ),
            )
        return

    if sql_requires_authorization(sql):
        operation = detect_operation(remaining)
        raise WriteOperationRequiresForceError(
            f"SQL operation '{operation}' is not proven read-only and requires explicit authorization and --force.",
            suggestion=(
                "This error is not authorization. Verify the complete SQL, leading SET context, "
                "project, schema, targets and effects before submitting with --allow-write --force."
            ),
        )


def extract_table_names(sql: str) -> list[str]:
    normalized = normalize_sql(sql)
    return list(dict.fromkeys(TABLE_NAME_RE.findall(normalized)))


def parse_select_projection(sql: str) -> list[str]:
    normalized = normalize_sql(sql)
    match = re.search(r"(?is)^select\s+(.*?)\s+from\b", normalized)
    if not match:
        match = re.search(r"(?is)^select\s+(.*)$", normalized)
    if not match:
        return []
    projection = match.group(1).strip()
    if projection == "*":
        return ["*"]
    return [part.strip() for part in projection.split(",") if part.strip()]


def projection_alias(expression: str, fallback_index: int) -> str:
    alias_match = re.search(r"(?i)\bas\s+([a-zA-Z_][\w]*)$", expression)
    if alias_match:
        return alias_match.group(1)
    bare = expression.split(".")[-1].strip()
    if bare == expression and "(" in expression:
        return f"_c{fallback_index}"
    return bare


_LIMIT_RE = re.compile(r'\bLIMIT\s+\d+', re.IGNORECASE)


def sql_has_limit(sql: str) -> bool:
    """Check if SQL contains a LIMIT clause."""
    return bool(_LIMIT_RE.search(normalize_sql(sql)))


_TABLE_PART_RE = re.compile(r"[A-Za-z0-9_]\w*")


def quote_table_name(table_name: str) -> str:
    parts = table_name.split(".")
    if any(not _TABLE_PART_RE.fullmatch(part) or part.isdigit() for part in parts):
        raise ValidationError(
            f"Invalid table name: {table_name}",
            suggestion="Use a plain table name or `project.table` form instead of passing a SQL fragment.",
        )
    if len(parts) > 3:
        raise ValidationError(
            f"Invalid table name: {table_name}",
            suggestion="Table names accept at most 3 dot-separated parts: `project.schema.table`, `project.table`, or `table`.",
        )
    return ".".join(f"`{part}`" for part in parts)


def sql_string_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def build_query_outline(sql: str) -> dict[str, Any]:
    return {
        "operation": detect_operation(sql),
        "normalized_sql": normalize_sql(sql),
        "tables_used": extract_table_names(sql),
        "projected_columns": parse_select_projection(sql),
    }
