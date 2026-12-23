"""FE fixtures and route assertions for the project-scoped Ops commands."""

import json
from xml.etree import ElementTree
from xml.sax.saxutils import escape

PROJECT = "test_project"
SCHEMA_PROJECT = "fixture_schema_project"
FIXTURE_DATE = "Thu, 01 Jan 2026 00:00:00 GMT"
ROOT = f"/projects/{PROJECT}"
FE_RECEIPT = (("x-odps-request-id", "fixture-fe-verified"),)

READS = {
    "permission.role.acl.get": ("POST", ROOT + "/authorization", "DESC ROLE `analytics`"),
    "permission.can-i": ("POST", ROOT + "/auth/", ""),
    "permission.audit.project": ("POST", ROOT + "/authorization", "LIST TRUSTEDPROJECTS"),
    "permission.role.policy": ("GET", ROOT + "/roles/analytics", "policy"),
    "permission.project.trusted-projects.list": ("POST", ROOT + "/authorization", "LIST TRUSTEDPROJECTS"),
    "permission.user.permissions": ("POST", ROOT + "/authorization", "SHOW GRANTS FOR `ALIYUN$example`"),
    "permission.package.list": ("POST", ROOT + "/authorization", "SHOW PACKAGES"),
    "catalog.resource.list": ("GET", ROOT + "/resources", "maxitems"),
    "catalog.resource.get": ("GET", ROOT + "/resources/example", ""),
    "project.status.get": ("GET", ROOT, "project"),
    "project.default-quota.get": ("GET", ROOT, "project"),
    "permission.user.get": ("GET", ROOT + "/users/example_user", ""),
}
WRITES = {
    "permission.role.create": ("POST", ROOT + "/authorization", "CREATE ROLE `fixture`"),
    "permission.role.update": ("PUT", ROOT + "/roles/fixture", "policy"),
    "permission.role.members.update": ("POST", ROOT + "/authorization", "GRANT `fixture` TO `ALIYUN$fixture`"),
    "permission.package.create": ("POST", ROOT + "/authorization", "CREATE PACKAGE `fixture`"),
    "permission.package.update": ("POST", ROOT + "/authorization", "ALLOW PROJECT `fixture_allowed` TO INSTALL PACKAGE `fixture`"),
    "network.project.ip-allowlist.update": ("PUT", ROOT, "odps.security.ip.whitelist"),
    "permission.project.trusted-projects.update": ("POST", ROOT + "/authorization", "ADD TRUSTEDPROJECT `fixture_trusted`"),
    "project.description.update": ("PUT", ROOT, "<Comment>fixture</Comment>"),
    "project.properties.update": ("PUT", ROOT, "odps.sql.validate.orderby.limit"),
    "permission.project.security.update": ("PUT", ROOT, "<LabelSecurity>false</LabelSecurity>"),
    "permission.project.tenant-role.update": ("POST", ROOT + "/authorization", "ADD TENANT ROLE `fixture` TO PROJECT `test_project`"),
    "catalog.schema.create": ("POST", f"/projects/{SCHEMA_PROJECT}/schemas", "<Name>fixture</Name>"),
    "storage.tier.set": ("POST", ROOT + "/instances", "'storagetier'='standard'"),
    "storage.lifecycle.update": ("POST", ROOT + "/instances", "'lifecycle_config'="),
}


def respond(handler, path, params, body, traffic):
    """Serve the exact wire cases absent from the seeded emulator."""
    method = handler.command
    if path == ROOT + "/authorization" and method == "POST" and body.lstrip().startswith(b"<"):
        query = ElementTree.fromstring(body).findtext("Query")
        replies = {
            "DESC ROLE `analytics`": {"ACL": {}},
            "LIST TRUSTEDPROJECTS": [],
            "SHOW GRANTS FOR `ALIYUN$example`": {"ACL": {}},
            "SHOW PACKAGES": {"CreatedPackages": [], "InstalledPackages": []},
        }
        writes = {marker for verb, target, marker in WRITES.values() if target == path and verb == method}
        writes.add("ADD TABLE fixture_orders TO PACKAGE fixture_share")
        if query in replies or query in writes or query == "ADD USER `ALIYUN$fixture`":
            traffic.append((method, path, query))
            result = json.dumps(replies.get(query, "OK"))
            handler.xml(f"<Authorization><Result>{escape(result)}</Result></Authorization>", headers=FE_RECEIPT)
            return True
    if (method, path) == ("POST", ROOT + "/auth/"):
        traffic.append((method, path, ""))
        return False  # The existing FE fixture returns ALLOW.
    if (method, path) == ("GET", ROOT + "/resources"):
        traffic.append((method, path, "maxitems" if "maxitems" in params else ""))
        handler.xml("<Resources><Marker/></Resources>", headers=FE_RECEIPT)
    elif (method, path) == ("GET", ROOT + "/resources/example"):
        traffic.append((method, path, ""))
        handler.respond("", headers=(*FE_RECEIPT, ("x-odps-resource-name", "example"),
                                    ("x-odps-resource-type", "file")))
    elif (method, path) == ("GET", ROOT) and "security_configuration" not in params:
        traffic.append((method, path, "project"))
        handler.xml("<Project><Name>test_project</Name><State>AVAILABLE</State><DefaultQuotaNickname>fixture</DefaultQuotaNickname>"
                    "<Comment>Release fixture</Comment>"
                    "<Properties><Property><Name>odps.default.quota</Name><Value>fixture</Value>"
                    "</Property><Property><Name>odps.schema.model.enabled</Name><Value>false</Value>"
                    "</Property></Properties></Project>",
                    headers=(*FE_RECEIPT, ("x-odps-owner", "fixture"),
                             ("x-odps-creation-time", FIXTURE_DATE), ("Last-Modified", FIXTURE_DATE)))
    elif (method, path) == ("GET", ROOT + "/users"):
        handler.xml("<Users><User><ID>123456</ID><DisplayName>ALIYUN$fixture</DisplayName></User><Marker/></Users>")
    elif (method, path) == ("GET", ROOT + "/users/example_user"):
        traffic.append((method, path, ""))
        handler.xml("<User><ID>example_user</ID><DisplayName>fixture@example.invalid</DisplayName><Label>0</Label></User>",
                    headers=FE_RECEIPT)
    elif path in {ROOT + "/roles/analytics", ROOT + "/roles/fixture"} and "policy" in params:
        traffic.append((method, path, "policy"))
        handler.respond('{"Version":"1","Statement":[]}' if method == "GET" else "", headers=FE_RECEIPT)
    elif (method, path) == ("GET", ROOT) and "security_configuration" in params:
        handler.xml("<SecurityConfiguration><LabelSecurity>true</LabelSecurity></SecurityConfiguration>", headers=FE_RECEIPT)
    elif (method, path) in {("PUT", ROOT), ("POST", f"/projects/{SCHEMA_PROJECT}/schemas")}:
        document = ElementTree.fromstring(body)
        expected_tag = "Schema" if path.endswith("/schemas") else (
            "SecurityConfiguration" if "security_configuration" in params else "Project"
        )
        if document.tag != expected_tag:
            return False
        traffic.extend((method, path, marker) for verb, target, marker in WRITES.values()
                       if verb == method and target == path and marker.encode() in body)
        handler.respond("", headers=FE_RECEIPT)
    elif (method, path) == ("GET", f"/projects/{SCHEMA_PROJECT}"):
        handler.xml(f"<Project><Name>{SCHEMA_PROJECT}</Name><Properties><Property>"
                    "<Name>odps.schema.model.enabled</Name><Value>true</Value></Property></Properties></Project>",
                    headers=(("x-odps-owner", "fixture"), ("x-odps-creation-time", FIXTURE_DATE),
                             ("Last-Modified", FIXTURE_DATE)))
    elif (method, path) == ("POST", ROOT + "/instances") and any(
        marker.encode() in body for command, (_, _, marker) in WRITES.items() if command.startswith("storage.")
    ):
        traffic.extend((method, path, marker) for verb, target, marker in WRITES.values()
                       if verb == method and target == path and marker.encode() in body)
        handler.respond("", status=201, headers=(("Location", ROOT + "/instances/fixture_fe_alter"),))
    elif (method, path) == ("GET", ROOT + "/instances/fixture_fe_alter"):
        if "taskstatus" in params:
            handler.xml("<Instance><Tasks><Task Type='SQL'><Name>AnonymousSQLTask</Name>"
                        "<Status>Success</Status></Task></Tasks></Instance>")
        else:
            handler.xml("<Instance><Status>Terminated</Status></Instance>")
    else:
        return False
    return True
