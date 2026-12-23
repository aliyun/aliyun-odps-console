import re

from ...contracts.native_operations import (
    PACKAGE_OBJECT_TYPES,
    SECURITY_OPERATIONS,
    TABLE_PRIVILEGES,
)
from ...exceptions import MaxCError, ValidationError
from .errors import translate_odps_error


def _identifier(value, kind, *, project=False):
    pattern = r"[A-Za-z_][A-Za-z0-9_-]{0,254}" if project else r"[A-Za-z_][A-Za-z0-9_]{0,254}"
    if not isinstance(value, str) or not re.fullmatch(pattern, value):
        raise ValidationError(f"Use an exact unquoted ODPS {kind} name.")
    return value


def _object_name(value, object_type, schema):
    if object_type == "resource":
        if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,127}(?:\.[A-Za-z0-9_]{1,32})?", value):
            raise ValidationError("Use the exact resource filename, without a project or wildcard.")
    else:
        _identifier(value, object_type)
    return f"{_identifier(schema, 'schema')}.{value}" if schema is not None else value


def _principal(value):
    if not isinstance(value, str) or not re.fullmatch(
        r"(?:ALIYUN\$[A-Za-z0-9_.@+-]+|RAM\$[A-Za-z0-9_.@+-]+:[A-Za-z0-9_.@+-]+)", value, re.IGNORECASE,
    ) or len(value) > 255:
        raise ValidationError("Use the exact ALIYUN$ or RAM$ principal returned by ODPS.")
    return f"`{value}`"


def _statement(command, name, *, object_type=None, object_name=None, schema=None, privilege=None, principal=None):
    if command not in SECURITY_OPERATIONS:
        raise ValidationError("Unsupported native ODPS security operation.")
    package = command.startswith("meta.package-")
    _identifier(name, "package" if package else "role")
    if command == "meta.package-describe":
        return f"DESCRIBE PACKAGE {name}"
    if package:
        if object_type not in PACKAGE_OBJECT_TYPES:
            raise ValidationError("Choose table, resource, or function for the Package object.")
        object_ref = _object_name(object_name, object_type, schema)
        if command == "meta.package-add-object":
            if object_type != "table" or privilege != "select":
                raise ValidationError("Package additions require the explicit select privilege on one table.")
            return f"ADD TABLE {object_ref} TO PACKAGE {name} WITH PRIVILEGES Select"
        return f"REMOVE {object_type.upper()} {object_ref} FROM PACKAGE {name}"
    if command == "auth.grant-role-member":
        return f"GRANT {name} TO {_principal(principal)}"
    if command == "auth.revoke-role-member":
        return f"REVOKE {name} FROM {_principal(principal)}"
    table = _object_name(object_name, "table", schema)
    if command == "auth.role-table-acl":
        return f"SHOW GRANTS FOR ROLE {name} ON TABLE {table}"
    if privilege not in TABLE_PRIVILEGES:
        raise ValidationError("Choose exactly one of select or describe for the role ACL.")
    verb, connector = ("GRANT", "TO") if command == "auth.grant-table-acl" else ("REVOKE", "FROM")
    return f"{verb} {TABLE_PRIVILEGES[privilege]} ON TABLE {table} {connector} ROLE {name}"


def execute_security_operation(client, command, project, name, **options):
    _identifier(project, "project", project=True)
    try:
        if command == "auth.role-members":
            _identifier(name, "role")
            return [user.display_name for user in client.list_role_users(name, project=project)]
        if command == "auth.execute":
            statement = options["statement"]
        else:
            statement = _statement(command, name, **options)
        source_project = client.get_project(project)
        result = source_project.run_security_query(statement, schema=options.get("schema"), output_json=False)
        if isinstance(result, source_project.AuthQueryInstance):
            result = result.wait_for_success()
        return result
    except MaxCError:
        raise
    except Exception as exc:
        raise translate_odps_error(exc, command) from exc
