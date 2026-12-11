"""Các client kết nối dịch vụ và hạ tầng bên ngoài."""

from importlib import import_module
from types import ModuleType

_MEDIA_CLIENT_MODULES = {
    "google_drive": "app.clients.connectors.google_drive",
    "lake": "app.clients.databases.lake",
}


def __getattr__(name: str) -> ModuleType:
    """Giữ đường dẫn client cũ cho luồng media đang dùng chúng."""
    module_name = _MEDIA_CLIENT_MODULES.get(name)
    if module_name is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")

    return import_module(module_name)
