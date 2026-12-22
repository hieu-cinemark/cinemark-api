"""Xác thực API: mọi route (trừ PUBLIC_PATHS) phải trả 401 khi thiếu khoá; thiếu API_AUTH_KEY thì không được khởi động."""

from __future__ import annotations

import pytest
from fastapi.routing import APIRoute, APIWebSocketRoute
from starlette.routing import Mount, Route, WebSocketRoute
from starlette.testclient import TestClient
from starlette.websockets import WebSocketDisconnect

from app.core.auth import PUBLIC_PATHS, ApiKeyMiddleware, ensure_auth_configured
from app.main import app


def _flatten(routes, prefix: str = "") -> list[tuple[object, str]]:
    """Duỗi các router lồng (FastAPI mới bọc include_router thành _IncludedRouter) thành (route, đường dẫn đầy đủ)."""
    found = []

    for route in routes:
        included = getattr(route, "original_router", None)

        if included is not None:
            found.extend(_flatten(included.routes, prefix + route.include_context.prefix))
        else:
            found.append((route, prefix + getattr(route, "path", "")))

    return found


def _http_routes() -> list[tuple[str, str]]:
    """Mọi (method, path) HTTP đã đăng ký, bỏ PUBLIC_PATHS."""
    found = []

    for route, path in _flatten(app.routes):
        if isinstance(route, (APIRoute, Route)) and path not in PUBLIC_PATHS:
            for method in route.methods - {"HEAD", "OPTIONS"}:
                found.append((method, path))

    return found


def _ws_paths() -> list[str]:
    found = []

    for route, path in _flatten(app.routes):
        if isinstance(route, (WebSocketRoute, APIWebSocketRoute)):
            found.append(path)

    return found


def _protected_client() -> TestClient:
    """Bọc app thật bằng ApiKeyMiddleware có khoá, không chạy startup (không đụng Kafka/D1)."""
    return TestClient(ApiKeyMiddleware(app, api_key="secret-key"), raise_server_exceptions=False)


def test_there_are_routes_to_sweep() -> None:
    assert len(_http_routes()) > 50
    assert _ws_paths()


def test_every_route_returns_401_without_key() -> None:
    client = _protected_client()
    failures = []

    for method, path in _http_routes():
        response = client.request(method, path)

        if response.status_code != 401:
            failures.append((method, path, response.status_code))

    assert not failures, f"Route không yêu cầu API key: {failures}"


def test_every_route_returns_401_with_wrong_key() -> None:
    client = _protected_client()
    failures = []

    for method, path in _http_routes():
        response = client.request(method, path, headers={"X-API-Key": "wrong"})

        if response.status_code != 401:
            failures.append((method, path, response.status_code))

    assert not failures, f"Route chấp nhận key sai: {failures}"


def test_websocket_without_key_is_closed() -> None:
    client = _protected_client()

    for path in _ws_paths():
        with pytest.raises(WebSocketDisconnect) as exc_info, client.websocket_connect(path):
            pass

        assert exc_info.value.code == 4401


def test_websocket_wrong_key_in_subprotocol_is_closed() -> None:
    client = _protected_client()

    for path in _ws_paths():
        with (
            pytest.raises(WebSocketDisconnect) as exc_info,
            client.websocket_connect(path, subprotocols=["x-api-key.wrong"]),
        ):
            pass

        assert exc_info.value.code == 4401


def test_startup_refuses_empty_key_unless_explicitly_allowed() -> None:
    with pytest.raises(RuntimeError):
        ensure_auth_configured("", False)

    with pytest.raises(RuntimeError):
        ensure_auth_configured(None, False)

    ensure_auth_configured("", True)
    ensure_auth_configured("secret-key", False)


def test_mounts_are_not_hiding_unprotected_routes() -> None:
    """Mount (vd. static) không đi qua APIRoute nên quét ở trên không thấy - liệt kê để người sửa biết khi có thêm."""
    mounts = [path for route, path in _flatten(app.routes) if isinstance(route, Mount)]

    assert mounts == []
