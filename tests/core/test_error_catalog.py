"""Danh mục lỗi API song ngữ (app/core/error_messages.py): đủ vi + en, mọi chỗ raise lỗi API đều dùng mã trong danh mục,
và body HTTP giữ các trường phẳng cũ cộng thêm `error_code` + `message_vi`."""

import ast
import re

from fastapi import FastAPI
from fastapi.testclient import TestClient

from app.core.error_messages import ERROR_CATALOG, LOCALES, pick_locale, placeholders, translate_error
from app.core.errors import AppError, NotFoundError, UpstreamError, ValidationError, register_exception_handlers
from tests.support.paths import REPO_ROOT

ROOT = REPO_ROOT
APP = ROOT / "app"
VI = re.compile(r"[À-ỹ]")


def test_every_code_has_both_languages():
    problems = []
    for code, entry in ERROR_CATALOG.items():
        if not re.fullmatch(r"[a-z][a-z0-9_]*", code):
            problems.append(f"{code}: mã lỗi phải là snake_case tiếng Anh")
        for locale in LOCALES:
            text = entry.get(locale)
            if not text or not text.strip():
                problems.append(f"{code}: thiếu câu {locale}")
        if set(entry) != set(LOCALES):
            problems.append(f"{code}: chỉ được có các ngôn ngữ {LOCALES}")
        if entry.get("vi") and not VI.search(entry["vi"]):
            problems.append(f"{code}: câu vi phải là tiếng Việt có dấu")
        if entry.get("en") and VI.search(entry["en"]):
            problems.append(f"{code}: câu en phải là tiếng Anh")
        if placeholders(entry.get("vi", "")) != placeholders(entry.get("en", "")):
            problems.append(f"{code}: vi và en phải có cùng tập placeholder")
    assert not problems, "\n".join(problems)


def _app_error_class_names() -> set[str]:
    """Tên mọi lớp là AppError hoặc con cháu của nó trong app/ (quét AST, lặp đến khi không thêm được nữa)."""
    class_bases: dict[str, list[str]] = {}
    for path in sorted(APP.rglob("*.py")):
        if "__pycache__" in path.parts:
            continue
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if isinstance(node, ast.ClassDef):
                class_bases[node.name] = [getattr(base, "id", "") or getattr(base, "attr", "") for base in node.bases]
    names = {"AppError"}
    changed = True
    while changed:
        changed = False
        for name, bases in class_bases.items():
            if name not in names and any(base in names for base in bases):
                names.add(name)
                changed = True
    return names


def test_every_raised_api_error_uses_catalog_code():
    api_errors = _app_error_class_names()
    problems = []
    raise_sites = 0
    for path in sorted(APP.rglob("*.py")):
        if "__pycache__" in path.parts:
            continue
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if not (isinstance(node, ast.Raise) and isinstance(node.exc, ast.Call)):
                continue
            func = node.exc.func
            name = getattr(func, "id", None) or getattr(func, "attr", "")
            if name == "HTTPException":
                problems.append(f"{path.relative_to(ROOT)}:{node.lineno}: dùng AppError thay cho HTTPException")
                continue
            if name not in api_errors:
                continue
            raise_sites += 1
            codes = [
                kw.value.value
                for kw in node.exc.keywords
                if kw.arg == "error_code" and isinstance(kw.value, ast.Constant) and isinstance(kw.value.value, str)
            ]
            if not codes:
                problems.append(f"{path.relative_to(ROOT)}:{node.lineno}: {name} thiếu error_code là chuỗi literal")
            elif codes[0] not in ERROR_CATALOG:
                problems.append(
                    f"{path.relative_to(ROOT)}:{node.lineno}: error_code {codes[0]!r} không có trong danh mục"
                )
    assert raise_sites > 100, "quét AST không thấy chỗ raise nào - kiểm tra lại test"
    assert not problems, "\n".join(problems)


def test_every_catalog_code_is_used():
    """Mã nào trong danh mục cũng phải có chỗ dùng (raise, hoặc mã chung của lớp lỗi / handler) - tránh mã mồ côi."""
    used: set[str] = set()
    for path in sorted(APP.rglob("*.py")):
        if "__pycache__" in path.parts or path.name == "error_messages.py":
            continue
        text = path.read_text(encoding="utf-8")
        for code in ERROR_CATALOG:
            if f'"{code}"' in text:
                used.add(code)
    assert sorted(set(ERROR_CATALOG) - used) == []


def test_placeholders_filled_by_params_at_raise_sites():
    """Chỗ raise truyền params thì tên param phải đúng tập placeholder của câu vi (không thiếu, không thừa)."""
    api_errors = _app_error_class_names()
    problems = []
    for path in sorted(APP.rglob("*.py")):
        if "__pycache__" in path.parts:
            continue
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if not (isinstance(node, ast.Raise) and isinstance(node.exc, ast.Call)):
                continue
            func = node.exc.func
            if (getattr(func, "id", None) or getattr(func, "attr", "")) not in api_errors:
                continue
            code = None
            names: set[str] = set()
            for kw in node.exc.keywords:
                if kw.arg == "error_code" and isinstance(kw.value, ast.Constant):
                    code = kw.value.value
                if kw.arg == "params" and isinstance(kw.value, ast.Dict):
                    names = {key.value for key in kw.value.keys if isinstance(key, ast.Constant)}
            if code in ERROR_CATALOG and placeholders(ERROR_CATALOG[code]["vi"]) != names:
                problems.append(
                    f"{path.relative_to(ROOT)}:{node.lineno}: params {sorted(names)} lệch placeholder của {code}"
                )
    assert not problems, "\n".join(problems)


def test_translate_error_fills_params():
    assert translate_error("account_not_found", {"account_id": 7}, "vi") == "Không tìm thấy tài khoản 7."
    assert translate_error("account_not_found", {"account_id": 7}, "en") == "Account 7 not found"
    assert translate_error("khong_co_ma", None, "vi") is None


def _client() -> TestClient:
    app = FastAPI()
    register_exception_handlers(app)

    @app.get("/not-found")
    async def not_found():
        raise NotFoundError("Account 5 not found", error_code="account_not_found", params={"account_id": 5})

    @app.get("/validation")
    async def validation():
        raise ValidationError("Invalid hashtag", error_code="hashtag_invalid")

    @app.get("/upstream")
    async def upstream():
        raise UpstreamError("Vector store unavailable")

    @app.get("/boom")
    async def boom():
        raise RuntimeError("secret internal detail")

    return TestClient(app, raise_server_exceptions=False)


def test_handler_keeps_flat_fields_and_adds_bilingual_fields():
    response = _client().get("/not-found")
    body = response.json()
    assert response.status_code == 404
    assert body["error"] == "Account 5 not found"
    assert body["code"] == "not_found"
    assert body["error_code"] == "account_not_found"
    assert body["message_vi"] == "Không tìm thấy tài khoản 5."
    assert body["params"] == {"account_id": 5}


def test_handler_without_params_omits_params_field():
    body = _client().get("/validation").json()
    assert body["error"] == "Invalid hashtag"
    assert body["code"] == "validation_error"
    assert body["error_code"] == "hashtag_invalid"
    assert body["message_vi"] == "Hashtag không hợp lệ."
    assert "params" not in body


def test_handler_falls_back_to_class_code_when_no_error_code():
    body = _client().get("/upstream").json()
    assert body["code"] == "upstream_error"
    assert body["error_code"] == "upstream_error"
    assert body["message_vi"] == ERROR_CATALOG["upstream_error"]["vi"]


def test_unexpected_error_hides_detail_but_has_vi_message():
    response = _client().get("/boom")
    body = response.json()
    assert response.status_code == 500
    assert body["error"] == "Something went wrong."
    assert body["code"] == "internal_error"
    assert body["error_code"] == "internal_error"
    assert body["message_vi"] == ERROR_CATALOG["internal_error"]["vi"]
    assert "secret" not in response.text


def test_request_validation_error_shape():
    app = FastAPI()
    register_exception_handlers(app)

    @app.get("/items/{item_id}")
    async def item(item_id: int):
        return {"id": item_id}

    response = TestClient(app).get("/items/abc")
    body = response.json()
    assert response.status_code == 422
    assert body["code"] == "request_invalid"
    assert body["error_code"] == "request_invalid"
    assert body["error"].startswith("Invalid request: ")
    assert body["message_vi"] == ERROR_CATALOG["request_invalid"]["vi"]


def test_app_error_subclass_defaults():
    error = AppError("x")
    assert error.error_code == "internal_error"
    assert error.params is None


def test_pick_locale_from_accept_language():
    assert pick_locale("en-US,en;q=0.9") == "en"
    assert pick_locale("fr-FR,en-GB;q=0.8") == "en"
    assert pick_locale("eng,envelope") == "vi"
    assert pick_locale("EN") == "en"
    assert pick_locale("vi-VN,vi;q=0.9") == "vi"
    assert pick_locale("fr-FR") == "vi"
    assert pick_locale("") == "vi"
    assert pick_locale(None) == "vi"


def test_message_follows_accept_language_and_keeps_old_fields():
    client = _client()

    vi = client.get("/not-found", headers={"Accept-Language": "vi-VN"}).json()
    en = client.get("/not-found", headers={"Accept-Language": "en-US,en;q=0.9"}).json()
    default = client.get("/not-found").json()

    assert vi["message"] == "Không tìm thấy tài khoản 5."
    assert en["message"] == "Account 5 not found"
    assert default["message"] == vi["message"]
    for body in (vi, en):
        assert body["error"] == "Account 5 not found"
        assert body["message_vi"] == "Không tìm thấy tài khoản 5."
        assert body["code"] == "not_found"
        assert body["error_code"] == "account_not_found"


def test_message_for_validation_and_unexpected_errors_follows_locale():
    app = FastAPI()
    register_exception_handlers(app)

    @app.get("/items/{item_id}")
    async def item(item_id: int):
        return {"id": item_id}

    client = TestClient(app)
    vi = client.get("/items/abc").json()
    en = client.get("/items/abc", headers={"Accept-Language": "en"}).json()
    assert vi["message"] == ERROR_CATALOG["request_invalid"]["vi"]
    assert en["message"] == ERROR_CATALOG["request_invalid"]["en"]

    boom = _client()
    assert (
        boom.get("/boom", headers={"Accept-Language": "en"}).json()["message"] == ERROR_CATALOG["internal_error"]["en"]
    )
    assert boom.get("/boom").json()["message"] == ERROR_CATALOG["internal_error"]["vi"]


def test_unauthorized_response_has_localized_message():
    from app.core.auth import ApiKeyMiddleware

    app = FastAPI()
    app.add_middleware(ApiKeyMiddleware, api_key="secret")

    @app.get("/x")
    async def route():
        return {}

    client = TestClient(app)
    en = client.get("/x", headers={"Accept-Language": "en"}).json()
    vi = client.get("/x").json()
    assert en["message"] == ERROR_CATALOG["unauthorized"]["en"]
    assert vi["message"] == ERROR_CATALOG["unauthorized"]["vi"]
    assert vi["message_vi"] == ERROR_CATALOG["unauthorized"]["vi"]
    assert en["error"] == "Missing or invalid API key."
