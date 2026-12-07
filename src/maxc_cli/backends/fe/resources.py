"""Front-end reads of project resources."""

import re
from datetime import datetime
from email.utils import parsedate_to_datetime
from urllib.parse import quote, unquote
from xml.etree import ElementTree

from ...exceptions import BackendConnectionError, MaxCError, ValidationError
from .errors import translate_odps_error

FE = "MaxCompute FE"


def epoch_millis(value):
    if value is None:
        return None
    return int(value.timestamp() * 1000)


def schema_hints(schema):
    if not schema:
        return {}
    return {"odps.namespace.schema": "true", "odps.sql.allow.namespace.schema": "true", "odps.default.schema": schema}


def resource_page(client, project, query):
    params = {"expectmarker": "true", "maxitems": query["maxItem"]}
    for source, target in (("name", "name"), ("schema", "curr_schema"), ("marker", "marker")):
        if query.get(source):
            params[target] = query[source]
    url = client.get_project(project).resource() + "/resources"
    response = client.rest.get(url, params=params, curr_project=project)
    root = ElementTree.fromstring(response.content)
    if root.tag != "Resources":
        raise BackendConnectionError("FE returned an invalid resource collection.")
    resources = []
    for resource in root.findall("Resource"):
        created = resource.findtext("CreationTime")
        name = resource.findtext("Name")
        if not name:
            raise BackendConnectionError("FE returned a resource without a name.")
        resources.append({
            "name": name, "schema": resource.findtext("SchemaName") or query.get("schema"),
            "owner": resource.findtext("Owner"), "type": (resource.findtext("ResourceType") or "").upper(),
            "creationTime": epoch_millis(parsedate_to_datetime(created)) if created else None,
        })
    if len(resources) > query["maxItem"]:
        raise BackendConnectionError("FE exceeded the requested resource page size.")
    return {"resources": resources, "marker": root.findtext("Marker") or None, "maxItem": len(resources)}, response


def resource_detail(client, project, schema, name):
    from odps.config import option_context
    from odps.models.resource import FileResource

    with option_context({"use_legacy_parsedate": False}):
        resource = client.get_resource(name, project=project, schema=schema)
        resource.reload()
    scope = [project.upper(), *([schema.upper()] if schema else []), name]
    value = {
        "name": resource.name, "schema": schema, "owner": resource.owner, "lastUpdator": resource.last_updator,
        "type": resource.type.name, "creationTime": epoch_millis(resource.creation_time),
        "lastModifiedTime": epoch_millis(resource.last_modified_time), "comment": resource.comment,
        "size": resource.size, "displayName": ".".join(scope),
    }
    if isinstance(resource, FileResource):
        value["contentMD5"] = resource.content_md5
    return value


def table_metadata(table, schema):
    table.reload()
    types = {"MANAGED_TABLE": "internal", "EXTERNAL_TABLE": "external",
             "VIRTUAL_VIEW": "virtualView", "MATERIALIZED_VIEW": "materializedView"}
    kind = table.type.name
    return {
        "projectName": table.project.name, "schema": schema, "name": table.name, "type": types.get(kind, kind),
        "lastModifiedTime": epoch_millis(table.last_data_modified_time),
        "partitionColumns": [{"name": column.name} for column in table.table_schema.partitions],
    }


def role_row(name, role_type=None):
    short = name.removeprefix("tenant.")
    if short.lower() in {"admin", "super_administrator"}:
        role_type = "admin"
    elif name.startswith("tenant.") or role_type is None:
        role_type = "resource"
    return {"name": name, "type": role_type}


def list_roles(client, project):
    url = client.get_project(project).resource() + "/roles"
    response = client.rest.get(url, params={"expectmarker": "true"}, curr_project=project)
    rows = []
    seen = set()
    while True:
        root = ElementTree.fromstring(response.content)
        if root.tag != "Roles":
            raise BackendConnectionError("FE returned an invalid role collection.")
        for role in root.findall("Role"):
            name = role.findtext("Name")
            if not name:
                raise BackendConnectionError("FE returned a role without a name.")
            rows.append(role_row(name, role.findtext("Type")))
        marker = root.findtext("Marker")
        if not marker:
            return rows
        if marker in seen:
            raise BackendConnectionError("FE repeated a role continuation marker.")
        seen.add(marker)
        response = client.rest.get(url, params={"expectmarker": "true", "marker": marker}, curr_project=project)


_SECURITY_LISTS = {
    "ListTenantRoles": "LIST TENANT ROLES",
    "GetTrustedProjects": "LIST TRUSTEDPROJECTS",
}

NATIVE_READS = frozenset({
    "GetTableInfo", "PreviewTable", "GetResourceInfo", "ListResources", "GetProject",
    "GetAclAuthInfo", "ListRoles", "ListProjectUsers", "ListUsersByRole", "GetRolePolicy", "ListTenantRoles",
    "GetTrustedProjects", "GetUserInfoByProject", "GetRoleAcl", "GetRoleAclOnObject",
    "ListUserPermissionsByProject", "ListPackages", "GetPackage",
})


ACL_KINDS = ("table", "resource", "function", "package", "project", "instance")


def sql_identifier(value):
    if not isinstance(value, str) or not value or len(value) > 256 or re.search(r"[`\\\x00-\x1f\x7f]", value):
        raise ValidationError("Use an exact ODPS identifier without backticks or control characters.")
    return f"`{value}`"


def sql_principal(value):
    if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9_.@+$/:-]{1,255}", value):
        raise ValidationError("Use the exact ODPS user name.")
    return f"`{value}`"


def security_resource(client, project, collection, name):
    return f"{client.get_project(project).resource()}/{collection}/{quote(name, safe='')}"


def security_document(client, project, statement):
    value = client.execute_security_query(statement, project=project)
    if not isinstance(value, dict):
        raise BackendConnectionError("FE returned an invalid security document.")
    return value


def actions(value):
    if not isinstance(value, list) or any(not isinstance(action, str) for action in value):
        raise BackendConnectionError("FE returned invalid privilege actions.")
    return value


def acl_groups(document, kinds):
    groups = {kind: [] for kind in kinds}
    for path, grants in document.items():
        parts = path.split("/")
        if len(parts) < 2 or parts[0].lower() != "projects":
            continue
        scope = parts[2:]
        schema = None
        if len(scope) >= 2 and scope[0].lower() == "schemas":
            schema, scope = scope[1], scope[2:]
        if scope and scope[0].lower() == "registration":
            scope = scope[1:]
        if len(scope) == 2:
            kind, name = scope[0].lower().removesuffix("s"), scope[1]
        elif not scope and schema is None:
            kind, name = "project", parts[1]
        else:
            continue
        if kind in groups:
            item = {"name": name, "actions": actions(grants)}
            if schema:
                item["schemaName"] = schema
            groups[kind].append(item)
    return groups


def user_permissions(document):
    result = {}
    for key in ("ACL", "Policy"):
        if key in document:
            result[key.lower()] = {
                subject: [{field.lower(): grant[field] for field in ("Action", "Effect", "Resource") if field in grant}
                          for grant in grants]
                for subject, grants in document[key].items()
            }
    for key in ("Creator", "Roles", "SuperPrivileges"):
        if key in document:
            result[key[0].lower() + key[1:]] = actions(document[key])
    return result


def package_rows(values, time_key):
    rows = []
    for value in values:
        row = {label: value[key] for key, label in (("PackageName", "name"), ("SourceProject", "sourceProject"),
                                                     ("Status", "status")) if key in value}
        if not row.get("name"):
            raise BackendConnectionError("FE returned a Package without a name.")
        time = value.get(time_key)
        if time is not None:
            row[time_key[0].lower() + time_key[1:]] = time if type(time) is int else epoch_millis(
                datetime.fromisoformat(time.replace("Z", "+00:00")),
            )
        rows.append(row)
    return rows


def package_details(document):
    keys = {key.casefold(): value for key, value in document.items()}
    result = {}
    if "allowedprojectlist" in keys:
        result["allowedProjectList"] = [
            {key.lower(): value for key, value in item.items() if key.lower() in {"project", "label"}}
            for item in keys["allowedprojectlist"]
        ]
    if keys.get("resourcelist"):
        result["resourceList"] = {kind: rows for kind, rows in acl_groups(keys["resourcelist"], ACL_KINDS[:3]).items() if rows}
    return result


def native_read(backend, action, path, query, body):
    client = backend.client
    path_parts = [unquote(part) for part in path.split("/")]
    project = query.get("projectName") if action == "ListUserPermissionsByProject" else path_parts[4]
    schema = query.get("schemaName") or query.get("schema")
    name = path_parts[6] if len(path_parts) > 6 else None
    response = None
    try:
        if action == "GetProject":
            response = client.rest.get(client.get_project(project).resource())
            root = ElementTree.fromstring(response.content)
            if root.tag != "Project" or root.findtext("Name") != project:
                raise BackendConnectionError("FE returned a different project.")
            value = {"name": project}
            state = root.findtext("State")
            if state is not None:
                value["status"] = state
            quota = root.find("DefaultQuotaNickname")
            if quota is not None:
                value["defaultQuota"] = quota.text
        elif action == "GetTableInfo":
            table = client.get_table(name, project=project, schema=schema)
            value = table_metadata(table, schema)
        elif action == "ListResources":
            value, response = resource_page(client, project, query)
        elif action == "GetResourceInfo":
            value = resource_detail(client, project, schema, name)
        elif action == "GetAclAuthInfo":
            table, = body
            permission = query["actionType"]
            allowed, _ = backend._check_permission(
                object_name=table, object_type="Table", action=permission, project=project, schema=schema,
            )
            value = {"result": [{"objectName": table, "objectType": "table", "actionType": permission,
                                 "isGranted": allowed}]}
        elif action == "ListRoles":
            value = {"roles": list_roles(client, project)}
        elif action in {"ListProjectUsers", "ListUsersByRole"}:
            users = (client.list_users(project=project) if action == "ListProjectUsers"
                     else client.list_role_users(name, project=project))
            value = {"users": [{"name": user.display_name} for user in users]}
        elif action == "GetRolePolicy":
            response = client.rest.get(security_resource(client, project, "roles", name), params={"policy": ""})
            value = response.content.decode("utf-8")
        elif action == "GetUserInfoByProject":
            response = client.rest.get(security_resource(client, project, "users", name))
            root = ElementTree.fromstring(response.content)
            value = {"id": root.findtext("ID"), "name": root.findtext("DisplayName"),
                     "securityLevel": int(root.findtext("Label") or 0)}
        elif action == "GetRoleAcl":
            document = security_document(client, project, f"DESC ROLE {sql_identifier(name)}")
            value = acl_groups(document.get("ACL", {}), ACL_KINDS)
        elif action == "GetRoleAclOnObject":
            kind = query["objectType"]
            target = sql_identifier(query["objectName"])
            if schema:
                target = f"{sql_identifier(schema)}.{target}"
            document = security_document(client, project, f"SHOW GRANTS FOR ROLE {sql_identifier(name)} ON {kind} {target}")
            acl = document.get("ACL") or {}
            rules = acl.get(f"role/{name}", [])
            value = {"actions": actions(rules[0]["Action"]) if rules else []}
        elif action == "ListUserPermissionsByProject":
            document = security_document(client, project, f"SHOW GRANTS FOR {sql_principal(query['userName'])}")
            return {"userInfoPermission": user_permissions(document)}
        elif action == "ListPackages":
            document = security_document(client, project, "SHOW PACKAGES")
            value = {"createdPackages": package_rows(document.get("CreatedPackages", []), "CreateTime"),
                     "installedPackages": package_rows(document.get("InstalledPackages", []), "InstallTime")}
        elif action == "GetPackage":
            reference = sql_identifier(name)
            if query.get("sourceProject"):
                reference = sql_identifier(query["sourceProject"]) + "." + reference
            document = security_document(client, project, f"DESCRIBE PACKAGE {reference}")
            value = package_details(document)
        else:
            value = client.execute_security_query(_SECURITY_LISTS[action], project=project)
            if not isinstance(value, list) or any(not isinstance(item, str) or not item for item in value):
                raise BackendConnectionError("FE returned an invalid security inventory.")
            if action == "ListTenantRoles":
                value = {"roles": [role_row(role, "resource") for role in value]}
    except MaxCError:
        raise
    except Exception as exc:
        error = translate_odps_error(exc, action)
        error.context = {**(error.context or {}), "action": action, "provider": FE}
        raise error from exc
    return {"data": value, "requestId": response.headers.get("x-odps-request-id") if response is not None else None}


def table_definition(client, project, schema, name):
    from ...exceptions import FeatureUnavailableError

    table = client.get_table(name, project=project, schema=schema)
    table.reload()
    if table.name != name or table.project.name != project:
        raise FeatureUnavailableError("FE returned a different table for its DDL definition.")
    if table.type.name in {"VIRTUAL_VIEW", "MATERIALIZED_VIEW"}:
        raise FeatureUnavailableError("The source did not return a bounded DDL definition.")
    target = ".".join(map(sql_identifier, (project, schema, name))) if schema else sql_identifier(name)
    run = client.run_sql(f"SHOW CREATE TABLE {target}", project=project, hints=schema_hints(schema))
    run.wait_for_success()
    results = run.get_task_results()
    if len(results) != 1:
        raise BackendConnectionError("FE returned an unexpected result for SHOW CREATE TABLE.")
    ddl = next(iter(results.values()))
    if not isinstance(ddl, str) or not ddl.strip() or len(ddl.encode("utf-8")) > 1024 * 1024:
        raise FeatureUnavailableError("The source did not return a bounded DDL definition.")
    return ddl
