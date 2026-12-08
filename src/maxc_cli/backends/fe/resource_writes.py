"""FE writes behind the existing structured Ops write contracts."""

import json
import re
from xml.etree import ElementTree

from ...exceptions import (
    BackendConnectionError,
    FeatureUnavailableError,
    MaxCError,
    ValidationError,
)
from .errors import translate_odps_error
from .project import XML_HEADERS, project_xml, xml_bytes
from .resources import FE, schema_hints, security_resource, sql_identifier, sql_principal

NATIVE_WRITES = frozenset({
    "CreateSchema", "UpdateTableLifecycle", "SetTableStorageTier", "UpdateProjectBasicMeta", "UpdateProjectProperties",
    "UpdateProjectIpWhiteList", "UpdateProjectSecurity", "UpdateProjectTrustedProjects", "UpdateTenantRole",
    "CreateRole", "UpdateRole", "UpdateUsersToRole", "CreatePackage", "UpdatePackage",
})


_SETTINGS = {
    "timezone": "odps.sql.timezone",
    "retentionDays": "odps.timemachine.retention.days",
    "allowFullScan": "odps.sql.allow.fullscan",
    "enableDecimal2": "odps.sql.decimal.odps2",
    "sqlMeteringMax": "odps.sql.metering.value.max",
    "enableTunnelQuotaRoute": "odps.tunnel.enable.quota.route",
    "fdcQuota": "odps.io.fdc.quota.name",
    "enableTieredStorage": "odps.tiered.storage.enable",
}

_SECURITY_XML = {
    "usingAcl": "CheckPermissionUsingAcl",
    "usingPolicy": "CheckPermissionUsingPolicy",
    "objectCreatorHasAccessPermission": "ObjectCreatorHasAccessPermission",
    "objectCreatorHasGrantPermission": "ObjectCreatorHasGrantPermission",
    "labelSecurity": "LabelSecurity",
    "enableDownloadPrivilege": "EnableDownloadPrivilege",
    "enableTenantResourceAccessControl": "EnableTenantResourceAccessControl",
    "enableRAMResourceAccessControl": "EnableRAMResourceAccessControl",
}


def text(value):
    return str(value).lower() if type(value) is bool else str(value)


def update_properties(client, rest, project, *, description=None, properties=None):
    if not properties and description is None:
        return None
    return rest.put(client.get_project(project).resource(),
                    data=project_xml(project, description=description, properties=properties), headers=XML_HEADERS)


def structured_properties(settings):
    result = {}
    if settings.get("enableDr") is not None:
        raise ValidationError("Use the disaster recovery commands to change a project's disaster recovery settings.")
    type_system = settings.get("typeSystem")
    if type_system is not None and type_system not in {"1", "2", "hive"}:
        raise ValidationError("Use type system 1, 2, or hive.")
    if type_system is not None:
        odps2 = type_system != "1"
        result.update({"odps.sql.hive.compatible": text(type_system == "hive"),
                       "odps.sql.type.system.odps2": text(odps2), "odps.sql.decimal.odps2": text(odps2)})
    result.update({wire: text(settings[key]) for key, wire in _SETTINGS.items() if settings.get(key) is not None})
    if settings.get("tableLifecycle"):
        lifecycle = settings["tableLifecycle"]
        for key, wire in (("type", "odps.table.lifecycle"), ("value", "odps.table.lifecycle.value")):
            if lifecycle.get(key) is not None:
                result[wire] = text(lifecycle[key])
    if settings.get("encryption"):
        encryption = settings["encryption"]
        enabled = encryption.get("enable", False)
        result["ENCRYPTION"] = json.dumps({
            "ENCRYPTION_ENABLE": text(enabled),
            "ENCRYPTION_ALGORITHM": encryption.get("algorithm") if enabled else "AES256",
            "ENCRYPTION_KEY": encryption.get("key") if enabled else "TEST",
        }, separators=(",", ":"))
    if not result:
        raise ValidationError("Supply at least one supported project setting.")
    return result


def set_node(parent, name, value):
    element = parent.find(name)
    if element is None:
        element = ElementTree.SubElement(parent, name)
    element.text = value
    return element


def update_security(client, rest, project, settings):
    resource = client.get_project(project).resource()
    params = {"security_configuration": ""}
    result = None
    protection = settings.get("projectProtection", {})
    if protection and "protected" not in protection:
        raise ValidationError("Supply the requested project protection state with the exception policy.")
    flags = {wire: text(settings[key]) for key, wire in _SECURITY_XML.items() if key in settings}
    # The existing service does not support enabling this flag through this action.
    if settings.get("enableRAMResourceAccessControl") is True:
        raise ValidationError("Enabling RAM resource access control is unavailable through this action.")
    if flags or protection:
        response = rest.get(resource, params=params)
        root = ElementTree.fromstring(response.content)
        if root.tag != "SecurityConfiguration":
            raise BackendConnectionError("FE returned an invalid project security configuration.")
        for name, value in flags.items():
            set_node(root, name, value)
        if protection:
            node = root.find("ProjectProtection")
            if node is None:
                node = ElementTree.SubElement(root, "ProjectProtection")
            node.set("Protected", text(protection["protected"]))
            set_node(node, "Exceptions", protection.get("exceptionPolicy") if protection["protected"] else None)
        result = rest.put(resource, params=params, data=xml_bytes(root), headers=XML_HEADERS)
    if "enableNamespacePrivilege" in settings:
        try:
            result = update_properties(client, rest, project, properties={
                "odps.security.enablenamespaceprivilege": text(settings["enableNamespacePrivilege"]),
            })
        except Exception as exc:
            if result is not None:
                raise BackendConnectionError("Project security was updated. Read back before retrying namespace changes.",
                                             context={"verification": "read_back_required"}) from exc
            raise
    return result


def schema_create(client, rest, project, name, comment):
    model = client.get_project(project)
    if not schema_model_enabled(model):
        raise FeatureUnavailableError("Creating a Schema requires a three-tier project.")
    root = ElementTree.Element("Schema")
    ElementTree.SubElement(root, "Name").text = name
    ElementTree.SubElement(root, "Project").text = project
    if comment is not None:
        ElementTree.SubElement(root, "Comment").text = comment
    ElementTree.SubElement(root, "IfNotExists").text = "false"
    return rest.post(f"{model.resource()}/schemas", data=xml_bytes(root), headers=XML_HEADERS)


def sql_literal(value):
    if any(ord(char) < 32 or ord(char) == 127 for char in value):
        raise ValidationError("Use partition values without control characters.")
    return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"


def partition_expression(spec):
    from odps.types import PartitionSpec

    try:
        partition = PartitionSpec(spec)
    except (TypeError, ValueError) as exc:
        raise ValidationError("Use an exact partition specification of key=value pairs.") from exc
    if not partition or any(not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", key) for key in partition.keys):
        raise ValidationError("Use exact partition column names.")
    return ",".join(f"{sql_identifier(key)}={sql_literal(value)}" for key, value in partition.items())


def table_ref(project, schema, name):
    return ".".join(sql_identifier(part) for part in (project, schema, name) if part is not None)


def schema_model_enabled(model):
    return str(model.get_property("odps.schema.model.enabled", "false")).lower() == "true"


def execute_sql(client, project, schema, statement):
    run = client.run_sql(statement, project=project, hints=schema_hints(schema))
    run.wait_for_success()


def set_storage_tiers(client, project, items):
    default_schema = None
    if any(not item.get("schemaName") for item in items) and schema_model_enabled(client.get_project(project)):
        default_schema = "default"
    failures = []
    errors = []
    for item in items:
        schema = item.get("schemaName") or default_schema
        try:
            reference = table_ref(project, schema, item["tableName"])
            clause = " SET TBLPROPERTIES"
            if item.get("partitionSpec"):
                reference += " PARTITION(" + partition_expression(item["partitionSpec"]) + ")"
                clause = " SET PARTITIONPROPERTIES"
            execute_sql(client, project, schema,
                        f"ALTER TABLE {reference}{clause} ('storagetier'='{item['storageTier']}')")
        except Exception as exc:
            error = exc if isinstance(exc, MaxCError) else translate_odps_error(exc, "set_storage_tier")
            errors.append(error)
            failures.append({**item, "errorCode": error.error_code, "errorMessage": error.message})
    if failures:
        error = errors[0]
        error.context = {
            **(error.context or {}),
            "completedOperations": len(items) - len(failures),
            "failedItems": failures,
        }
        raise error
    return []


def run_security(client, project, statements, *, completed=0):
    for index, statement in enumerate(statements, completed):
        try:
            client.execute_security_query(statement, project=project, output_json=False)
        except Exception as exc:
            error = exc if isinstance(exc, MaxCError) else translate_odps_error(exc, "FE security mutation")
            error.context = {**(error.context or {}), "completedOperations": index, "verification": "read_back_required"}
            if error is exc:
                raise
            raise error from exc


def object_reference(item):
    name = sql_identifier(item["name"])
    schema = item.get("schemaName")
    return f"{sql_identifier(schema)}.{name}" if schema else name


def role_acl(role, acl, *, grant):
    verb, direction = ("GRANT", "TO") if grant else ("REVOKE", "FROM")
    return [f"{verb} {', '.join(item['actions'])} ON {kind} {object_reference(item)} {direction} ROLE {role}"
            for kind, items in acl.items() for item in items]


def package_change(package, batch, *, add):
    verb, direction = ("ADD", "TO") if add else ("REMOVE", "FROM")
    commands = []
    for item in batch.get("allowedProjectList", []):
        statement = f"{'ALLOW' if add else 'DISALLOW'} PROJECT {sql_identifier(item['project'])} TO INSTALL PACKAGE {package}"
        if add and item.get("label"):
            if not re.fullmatch(r"[0-9]+", item["label"]):
                raise ValidationError("Use a numeric Package security label.")
            statement += " USING LABEL " + item["label"]
        commands.append(statement)
    for kind, items in batch.get("resourceList", {}).items():
        for item in items:
            statement = f"{verb} {kind} {object_reference(item)} {direction} PACKAGE {package}"
            if add and item.get("actions"):
                statement += " WITH PRIVILEGES " + ",".join(item["actions"])
            commands.append(statement)
    return commands


def apply_create(client, project, create, apply, rollback):
    run_security(client, project, [create])
    try:
        apply()
    except MaxCError as error:
        if isinstance(error, BackendConnectionError):
            raise
        try:
            run_security(client, project, [rollback])
        except MaxCError as cleanup:
            raise BackendConnectionError("Creation succeeded and rollback could not be verified.",
                                         context={"verification": "read_back_required"}) from cleanup
        raise


def apply_role(client, rest, project, action, request, body):
    name = request["role_name"]
    role = sql_identifier(name)
    if action == "UpdateUsersToRole":
        add = [(name, sql_principal(name)) for name in request.get("add_user_names", [])]
        remove = [sql_principal(name) for name in request.get("remove_user_names", [])]
        existing = {user.display_name for user in client.list_users(project=project)} if add else set()
        for user, principal in add:
            if user not in existing:
                try:
                    run_security(client, project, [f"ADD USER {principal}"])
                except MaxCError as exc:
                    if isinstance(exc, BackendConnectionError):
                        raise
                    # The server can recognize an existing project member under a different display name.
        statements = [f"GRANT {role} TO {principal}" for _, principal in add]
        statements.extend(f"REVOKE {role} FROM {principal}" for principal in remove)
        run_security(client, project, statements)
        return
    creating = action == "CreateRole"
    acl = body.get("acl", {})
    statements = role_acl(role, acl if creating else acl.get("grant", {}), grant=True)
    if not creating:
        statements.extend(role_acl(role, acl.get("revoke", {}), grant=False))

    def apply():
        if "policy" in body:
            try:
                rest.put(security_resource(client, project, "roles", name), params={"policy": ""}, data=body["policy"])
            except Exception as exc:
                raise translate_odps_error(exc, "FE role policy mutation") from exc
        run_security(client, project, statements, completed=int("policy" in body))

    if creating:
        create = f"CREATE ROLE {role}"
        if body.get("type"):
            create += f''' PRIVILEGEPROPERTIES("type"="{body['type']}")'''
        apply_create(client, project, create, apply, f"DROP ROLE {role}")
    else:
        apply()


def apply_package(client, project, action, request, body):
    name = request["package_name"]
    package = sql_identifier(name)
    if action == "UpdatePackage":
        commands = package_change(package, body.get("add", {}), add=True)
        commands.extend(package_change(package, body.get("remove", {}), add=False))
        run_security(client, project, commands)
    elif request.get("is_install"):
        qualifier, dot, local = name.partition(".")
        if not dot:
            raise ValidationError("Supply the source project and Package name.")
        run_security(client, project, [f"INSTALL PACKAGE {sql_identifier(qualifier)}.{sql_identifier(local)}"])
    else:
        commands = package_change(package, body, add=True)
        apply_create(client, project, f"CREATE PACKAGE {package}", lambda: run_security(client, project, commands),
                     f"DROP PACKAGE {package}")


def native_write(backend, action, request, body):
    from odps.config import option_context

    client = backend.client
    project = request["project_name"]
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_-]*", project):
        raise ValidationError("Use an exact ODPS project name, without qualifiers.")
    response = None
    outcome = "success"
    if isinstance(body, str):
        body = json.loads(body)
    try:
        with option_context({"retry_times": 0}):
            clone = getattr(client.rest, "with_retry_enabled", None)
            rest = clone(False) if clone else client.rest
            if action == "CreateSchema":
                response = schema_create(client, rest, project, request["schema_name"], request.get("comment"))
            elif action == "UpdateTableLifecycle":
                schema = request.get("schema_name")
                name = table_ref(project, schema, request["table_name"])
                rule = sql_literal(json.dumps(body, separators=(",", ":")))
                execute_sql(client, project, schema, f"ALTER TABLE {name} SET TBLPROPERTIES ('lifecycle_config'={rule})")
            elif action == "SetTableStorageTier":
                outcome = set_storage_tiers(client, project, body)
            elif action == "UpdateProjectBasicMeta":
                properties = structured_properties(body["properties"]) if "properties" in body else None
                response = update_properties(client, rest, project, description=body.get("comment"), properties=properties)
            elif action == "UpdateProjectProperties":
                response = update_properties(client, rest, project, properties=json.loads(body["properties"]))
            elif action == "UpdateProjectIpWhiteList":
                lists = body["ipWhiteList"]
                fields = {"ipList": "odps.security.ip.whitelist", "vpcIpList": "odps.security.vpc.whitelist"}
                properties = {fields[key]: value for key, value in lists.items()}
                current = client.get_project(project)
                current.reload(all_props=True)
                if not any((current.properties or {}).get(wire) for wire in fields.values()):
                    for wire in fields.values():
                        properties.setdefault(wire, "\\N")
                response = update_properties(client, rest, project, properties=properties)
            elif action == "UpdateProjectSecurity":
                response = update_security(client, rest, project, body)
            elif action == "UpdateProjectTrustedProjects":
                run_security(client, project, [f"{verb} TRUSTEDPROJECT {sql_identifier(name)}"
                             for key, verb in (("add", "ADD"), ("remove", "REMOVE")) for name in body[key]])
            elif action == "UpdateTenantRole":
                verb, direction = ("ADD", "TO") if body["action"] == "enable" else ("REMOVE", "FROM")
                run_security(client, project, [f"{verb} TENANT ROLE {sql_identifier(request['role_name'])} "
                                               f"{direction} PROJECT {sql_identifier(project)}"])
            elif action in {"CreateRole", "UpdateRole", "UpdateUsersToRole"}:
                apply_role(client, rest, project, action, request, body)
            else:
                apply_package(client, project, action, request, body)
    except Exception as exc:
        error = exc if isinstance(exc, MaxCError) else translate_odps_error(exc, action)
        error.context = {**(error.context or {}), "action": action, "provider": FE, "verification": "read_back_required"}
        if error is exc:
            raise
        raise error from exc
    request_id = response.headers.get("x-odps-request-id") if response is not None else None
    return outcome, request_id
