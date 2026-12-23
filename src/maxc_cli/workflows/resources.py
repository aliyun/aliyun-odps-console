"""Resources operations."""


from ..exceptions import (
    FeatureUnavailableError,
)
from ..models import (
    Envelope,
)


def ops_read(self, command, operation, request):
    data = self.backend.read_ops(operation, request)
    envelope = Envelope(command=command, status="success", data=data)
    self.log(command, envelope.status, envelope.metadata)
    return envelope


def ops_write(self, command: str, request: dict) -> Envelope:
    if not self.remote_jobs:
        raise FeatureUnavailableError("Resource changes require a MaxCompute backend.")
    envelope = Envelope(command=command, status="success", data=self.backend.write_ops(command, request))
    self.log(envelope.command, envelope.status, envelope.metadata)
    return envelope


def tenant_settings(self, key, enabled=None, *, acknowledge_exposure=False):
    if enabled is None:
        command = "meta.tenant.settings.get"
        data = self.backend.read_tenant_settings(key)
    else:
        if not self.remote_jobs:
            raise FeatureUnavailableError("Tenant settings changes require a MaxCompute backend.")
        command = "meta.tenant.settings.set"
        data = self.backend.set_tenant_setting(key, enabled, acknowledge_exposure=acknowledge_exposure)
    envelope = Envelope(command=command, status="success", data=data)
    self.log(command, envelope.status, envelope.metadata)
    return envelope


def native_create(self, command, target, project, name):
    self.backend.create_named_object(target, project, name)
    envelope = Envelope(command=command, status="success", data={"name": name, "type": target},
                        metadata={"project": project, "backend": "odps"})
    self.log(command, envelope.status, envelope.metadata)
    return envelope


def native_security(self, command, project, name, **options):
    result = self.backend.native_security(command, project, name, **options)
    # An arbitrary command may contain account names or policies. Do not echo its text.
    data = {"result": result} if command == "auth.execute" else {"name": name, **options, "result": result}
    envelope = Envelope(command=command, status="success", data=data,
                        metadata={"project": project, "backend": "odps"})
    self.log(command, envelope.status, envelope.metadata)
    return envelope


def native_project(self, command, project, **options):
    data = self.backend.native_project(command, project, **options)
    backend = "openapi" if "source" in data else "odps"
    envelope = Envelope(command=command, status="success", data=data,
                        metadata={"project": project, "backend": backend})
    self.log(command, envelope.status, envelope.metadata)
    return envelope
