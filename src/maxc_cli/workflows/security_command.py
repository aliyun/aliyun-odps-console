"""Single-command boundary for the project authorization service."""

import re

from ..exceptions import ValidationError

# Mirror the command families handled by odpscmd's AuthorizationCommand.
# FE validates the actual syntax, identities, permissions and resource scope.
_SECURITY = re.compile(
    r"(?:GRANT|REVOKE|WHOAMI|CLEAR\s+EXPIRED\s+GRANTS"
    r"|SHOW\s+(?:GRANTS?|ACL|PACKAGES?|LABELS?|ROLES?|PRINCIPALS|PRIV(?:ILEGES)?)"
    r"|LIST\s+(?:USERS|ROLES|TRUSTEDPROJECTS|ACCOUNTPROVIDERS|GROUPS|TENANT\s+(?:USERS|ROLES))"
    r"|(?:CREATE|DROP|DESC|DESCRIBE)\s+(?:ROLE|PACKAGE|TENANT\s+ROLE)"
    r"|(?:ADD|REMOVE)\s+(?:USER|TRUSTEDPROJECT|ACCOUNTPROVIDER|GROUP|TENANT\s+(?:USER|ROLE))"
    r"|ADD\s+.+?\s+TO\s+PACKAGE|REMOVE\s+.+?\s+FROM\s+PACKAGE"
    r"|ALTER\s+(?:USER|GROUP)|(?:DELETE|INSTALL|UNINSTALL)\s+PACKAGE"
    r"|(?:ALLOW|DISALLOW)\s+PROJECT|(?:SET|UNSET)\s+LABEL)(?=\s|$)",
    re.IGNORECASE | re.ASCII | re.DOTALL,
)


def single_security_command(command: str) -> str:
    text = command.strip()
    if text.endswith(";"):
        text = text[:-1].rstrip()
    if not text or any(mark in text for mark in (";", "--", "/*", "*/", "\x00")):
        raise ValidationError("Supply one security command without comments or embedded semicolons.")
    if not _SECURITY.match(text):
        raise ValidationError("Use a MaxCompute security command such as CREATE PACKAGE, GRANT or SHOW GRANTS.")
    return text
