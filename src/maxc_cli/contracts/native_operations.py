PROJECT_PROPERTY_VALUES = {"odps.sql.validate.orderby.limit": ("true", "false")}
PROJECT_OPERATIONS = {
    "meta.project.get": ("read", "Read the project description or one exact raw property"),
    "meta.project.update-description": ("data_mutation", "Set only the native ODPS project description"),
    "meta.project.update-properties": ("data_mutation", "Set one supported native ODPS project property"),
    "meta.project.enable-schema": ("data_mutation", "Upgrade a two-tier project to the three-tier Schema model"),
}

SECURITY_OPERATIONS = {
    "meta.package-add-object": ("package_resources", True, ("object_type", "object_name", "privilege")),
    "meta.package-remove-object": ("package_resources", True, ("object_type", "object_name")),
    "meta.package-describe": ("package_resources", False, ()),
    "auth.grant-table-acl": ("role_table_acl", True, ("object_name", "privilege")),
    "auth.revoke-table-acl": ("role_table_acl", True, ("object_name", "privilege")),
    "auth.role-table-acl": ("role_table_acl", False, ("object_name",)),
    "auth.grant-role-member": ("role_membership", True, ("principal",)),
    "auth.revoke-role-member": ("role_membership", True, ("principal",)),
    "auth.role-members": ("role_membership", False, ()),
}
PACKAGE_OBJECT_TYPES = ("table", "resource", "function")
TABLE_PRIVILEGES = {"select": "Select", "describe": "Describe"}
