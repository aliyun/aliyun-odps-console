import re
from xml.etree import ElementTree

from ...contracts.native_operations import PROJECT_OPERATIONS, PROJECT_PROPERTY_VALUES
from ...exceptions import FeatureUnavailableError, MaxCError, ValidationError
from .errors import translate_odps_error

XML_HEADERS = {"Content-Type": "application/xml"}


def project_xml(project, *, description=None, properties=None):
    document = ElementTree.Element("Project")
    ElementTree.SubElement(document, "Name").text = project
    if description is not None:
        ElementTree.SubElement(document, "Comment").text = description
    if properties:
        group = ElementTree.SubElement(document, "Properties")
        for key, value in properties.items():
            entry = ElementTree.SubElement(group, "Property")
            ElementTree.SubElement(entry, "Name").text = key
            ElementTree.SubElement(entry, "Value").text = value
    return xml_bytes(document)


def xml_bytes(document):
    data = ElementTree.tostring(document, encoding="utf-8", short_empty_elements=False)
    try:
        ElementTree.fromstring(data)
    except ElementTree.ParseError as exc:
        raise ValidationError("The request contains characters that ODPS XML cannot represent.") from exc
    return data


def project_operation(client, command, project, *, key=None, value=None, description=None):
    if not isinstance(project, str) or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_-]{0,254}", project):
        raise ValidationError("Use an exact ODPS project name, without qualifiers.")
    if command not in PROJECT_OPERATIONS:
        raise ValidationError("Unsupported native ODPS project operation.")
    if command == "meta.project.get":
        if key is not None and not re.fullmatch(r"[A-Za-z][A-Za-z0-9_.-]{0,127}", key):
            raise ValidationError("Use one exact ODPS property key.")
        payload = None
    else:
        if command == "meta.project.update-description":
            if not isinstance(description, str) or len(description.encode("utf-8")) > 1024 or any(
                ord(char) < 32 and char not in "\t\n" or ord(char) in (0xFFFE, 0xFFFF) for char in description
            ):
                raise ValidationError("Use a valid XML description of up to 1024 UTF-8 bytes.")
            payload = project_xml(project, description=description)
            requested = {"description": description}
        else:
            if key not in PROJECT_PROPERTY_VALUES or value not in PROJECT_PROPERTY_VALUES[key]:
                raise ValidationError("Use a supported project property key and its exact string value.")
            payload = project_xml(project, properties={key: value})
            requested = {"key": key, "value": value}
    try:
        source = client.get_project(project)
        if payload is None:
            source.reload(all_props=key is not None)
            if key is None:
                return {"description": source.comment}
            properties = source.properties or {}
            return {"key": key, "value": properties.get(key), "present": key in properties}
        clone = getattr(client.rest, "with_retry_enabled", None)
        if clone is None:
            raise FeatureUnavailableError("This native project update requires an ODPS SDK with per-client retry control.")
        clone(False).put(source.resource(), data=payload, headers=XML_HEADERS)
        return {**requested, "verification": "read_back_required"}
    except MaxCError:
        raise
    except Exception as exc:
        raise translate_odps_error(exc, command) from exc
