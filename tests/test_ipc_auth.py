"""Tests for QMT Bridge V1 single static Bearer token authentication."""
import asyncio
import json
import os
from pathlib import Path
import threading
from unittest.mock import patch

from fastapi.testclient import TestClient
import pytest

from service.ipc_bridge.__main__ import main
from service.ipc_bridge.app import BridgeHost, create_app
from service.ipc_bridge.auth import (
    BearerAuthMiddleware,
    MIN_TOKEN_LENGTH,
    UNAUTHORIZED_BODY,
    validate_token,
)
from service.ipc_bridge.config import Config
from service.ipc_bridge.transport.pipe.client import RemoteError


VALID_TOKEN = "stg-0123456789abcdef0123456789abcdef"
OTHER_TOKEN = "prd-fedcba9876543210fedcba9876543210"
EXPECTED_ERROR_JSON = {
    "error": {
        "code": "UNAUTHORIZED",
        "message": "Invalid or missing authentication token",
    }
}


class SpyHost:
    def __init__(self):
        self.calls = []
        self.logs = []
        self.started = False
        self.stopped = False
        self.command_slots = threading.BoundedSemaphore(128)

    def start(self):
        self.started = True

    def stop(self):
        self.stopped = True

    def log(self, level, message, **fields):
        self.logs.append((level, message, fields))

    def handle(self, method, params, verb):
        self.calls.append((method, params, verb))
        if method == "health":
            return 200, {"http_running": True}
        if method == "conflict":
            raise RemoteError(409, "IDEMPOTENCY_CONFLICT", "different content")
        if method == "boom":
            raise RuntimeError("internal-secret-do-not-expose")
        return (202 if method == "submit_order" else 200), {"method": method, "params": params}


def _assert_unauthorized(response):
    assert response.status_code == 401
    assert response.headers.get("www-authenticate") == "Bearer"
    assert response.headers.get("content-type", "").startswith("application/json")
    assert response.content == UNAUTHORIZED_BODY
    assert response.json() == EXPECTED_ERROR_JSON


def _run_raw_asgi(app, scope, receive=None):
    sent = []

    async def default_receive():
        raise AssertionError("receive() must not be called on unauthenticated requests")

    async def send(message):
        sent.append(message)

    asyncio.run(app(scope, receive or default_receive, send))
    return sent


# 1. Startup fails when QMT_BRIDGE_TOKEN is missing, empty, whitespace, < 32, or non-ASCII.
@pytest.mark.parametrize(
    "bad_token",
    [
        None,
        "",
        "short-token-31-chars-0123456789",
        " " * 32,
        "abc def-0123456789abcdef0123456789",
        "abc\tdef-0123456789abcdef0123456789",
        "abc\ndef-0123456789abcdef0123456789",
        "abc\rdef-0123456789abcdef0123456789",
        " non-leading-space-0123456789abcdef",
        "trailing-space-0123456789abcdef0123 ",
        "non-ascii-\u4e2d\u6587-0123456789abcdef012345",
        "ctrl-\x00-0123456789abcdef0123456789abc",
    ],
)
def test_startup_rejects_missing_or_invalid_token(tmp_path, monkeypatch, bad_token):
    if bad_token is None:
        env = {}
    else:
        env = {"QMT_BRIDGE_TOKEN": bad_token}

    with pytest.raises(ValueError) as exc_info:
        Config.from_env(env)
    assert "QMT_BRIDGE_TOKEN" in str(exc_info.value)
    if bad_token and len(bad_token) >= 4:
        assert bad_token not in str(exc_info.value)

    if bad_token is not None:
        with pytest.raises(ValueError) as app_exc:
            create_app(Config(token=bad_token))
        if len(bad_token) >= 4:
            assert bad_token not in str(app_exc.value)
        with pytest.raises(ValueError):
            validate_token(bad_token)

    # main() must fail before create_app or uvicorn.run.
    monkeypatch.chdir(tmp_path)
    Path(".env.staging").write_text("QMT_BRIDGE_ID=staging\n", encoding="utf-8")
    if bad_token is None or "\x00" not in bad_token:
        env_override = {} if bad_token is None else {"QMT_BRIDGE_TOKEN": bad_token}
        with patch.dict(os.environ, env_override, clear=True), \
                patch("service.ipc_bridge.app.create_app") as mock_create, \
                patch("uvicorn.run") as mock_run, \
                pytest.raises(ValueError):
            main(["--env-file", ".env.staging"])
        mock_create.assert_not_called()
        mock_run.assert_not_called()

    if bad_token is not None and not any(ch in bad_token for ch in ("\n", "\r", "\x00", '"')):
        Path(".env.staging").write_text(
            f'QMT_BRIDGE_ID=staging\nQMT_BRIDGE_TOKEN="{bad_token}"\n',
            encoding="utf-8",
        )
        with patch.dict(os.environ, {}, clear=True), \
                patch("service.ipc_bridge.app.create_app") as mock_create, \
                patch("uvicorn.run") as mock_run, \
                pytest.raises(ValueError):
            main(["--env-file", ".env.staging"])
        mock_create.assert_not_called()
        mock_run.assert_not_called()


def test_create_app_rejects_default_empty_config_before_creating_host():
    with patch("service.ipc_bridge.app.BridgeHost") as mock_host, \
            pytest.raises(ValueError, match="QMT_BRIDGE_TOKEN"):
        create_app(Config())
    mock_host.assert_not_called()


def test_exact_min_length_32_token_is_accepted():
    tok32 = "a" * MIN_TOKEN_LENGTH
    cfg = Config.from_env({"QMT_BRIDGE_TOKEN": tok32})
    assert cfg.token == tok32
    host = SpyHost()
    with TestClient(create_app(cfg, host)) as client:
        r = client.get("/health", headers={"Authorization": f"Bearer {tok32}"})
        assert r.status_code == 200


# 2. Valid Authorization: Bearer <token> preserves normal GET/POST behavior and status codes.
def test_valid_bearer_token_preserves_normal_http_contract():
    host = SpyHost()
    app = create_app(Config(token=VALID_TOKEN), host)
    headers = {"Authorization": f"Bearer {VALID_TOKEN}"}
    with TestClient(app) as client:
        assert client.get("/health", headers=headers).status_code == 200
        assert client.get("/account", headers={"authorization": f"Bearer {VALID_TOKEN}"}).status_code == 200
        assert client.post("/submit_order", json={"k": 1}, headers=headers).status_code == 202
        assert client.get("/conflict", headers=headers).status_code == 409
        assert client.get("/boom", headers=headers).status_code == 503
        assert client.post("/account", content="{", headers=headers).status_code == 400
        assert client.put("/account", headers=headers).status_code == 405
        assert client.get("/a/b", headers=headers).status_code == 404
        assert client.post("/account", content="x" * (1024 * 1024 + 1), headers=headers).status_code == 413


# 3 & 4. Missing token and wrong token -> 401 + WWW-Authenticate: Bearer + exact JSON payload.
def test_missing_and_wrong_token_return_401():
    host = SpyHost()
    with TestClient(create_app(Config(token=VALID_TOKEN), host)) as client:
        _assert_unauthorized(client.get("/account"))
        _assert_unauthorized(client.get("/account", headers={"Authorization": f"Bearer {OTHER_TOKEN}"}))
        _assert_unauthorized(client.get("/account", headers={"Authorization": f"Bearer {VALID_TOKEN[:-1]}x"}))
    assert host.calls == []


# 5. Malformed Authorization header -> 401.
@pytest.mark.parametrize(
    "header_value",
    [
        f"Token {VALID_TOKEN}",
        f"Basic {VALID_TOKEN}",
        f"bearer {VALID_TOKEN}",
        "Bearer",
        "Bearer ",
        f"Bearer  {VALID_TOKEN}",
        f"Bearer {VALID_TOKEN} ",
        f" Bearer {VALID_TOKEN}",
        f"Bearer\t{VALID_TOKEN}",
        VALID_TOKEN,
    ],
)
def test_malformed_authorization_header_returns_401(header_value):
    host = SpyHost()
    with TestClient(create_app(Config(token=VALID_TOKEN), host)) as client:
        r = client.get("/account", headers={"Authorization": header_value})
        _assert_unauthorized(r)
    assert host.calls == []


def test_non_ascii_and_non_utf8_authorization_bytes_return_401():
    host = SpyHost()
    app = create_app(Config(token=VALID_TOKEN), host)
    for bad_bytes in (
        b"Bearer \x80\xff" + VALID_TOKEN.encode("ascii"),
        ("Bearer " + "\u4e2d\u6587" + VALID_TOKEN).encode("utf-8"),
    ):
        sent = _run_raw_asgi(
            app,
            {
                "type": "http",
                "method": "GET",
                "path": "/account",
                "headers": [(b"authorization", bad_bytes)],
            },
        )
        assert sent[0]["type"] == "http.response.start"
        assert sent[0]["status"] == 401
        header_map = dict(sent[0]["headers"])
        assert header_map[b"www-authenticate"] == b"Bearer"
        assert sent[1]["body"] == UNAUTHORIZED_BODY
    assert host.calls == []


# 6. Duplicate Authorization headers (both valid or mixed) -> 401.
def test_duplicate_authorization_headers_return_401():
    host = SpyHost()
    app = create_app(Config(token=VALID_TOKEN), host)
    with TestClient(app) as client:
        r1 = client.get(
            "/account",
            headers=[
                ("Authorization", f"Bearer {VALID_TOKEN}"),
                ("Authorization", f"Bearer {VALID_TOKEN}"),
            ],
        )
        _assert_unauthorized(r1)
        r2 = client.get(
            "/account",
            headers=[
                ("Authorization", f"Bearer {VALID_TOKEN}"),
                ("Authorization", f"Bearer {OTHER_TOKEN}"),
            ],
        )
        _assert_unauthorized(r2)

    sent = _run_raw_asgi(
        app,
        {
            "type": "http",
            "method": "GET",
            "path": "/account",
            "headers": [
                (b"authorization", f"Bearer {VALID_TOKEN}".encode("ascii")),
                (b"Authorization", f"Bearer {VALID_TOKEN}".encode("ascii")),
            ],
        },
    )
    assert sent[0]["status"] == 401
    assert host.calls == []


# 7. Token in query param / cookie / JSON body without valid header -> 401.
def test_token_in_query_cookie_or_body_is_rejected():
    host = SpyHost()
    with TestClient(create_app(Config(token=VALID_TOKEN), host)) as client:
        _assert_unauthorized(client.get(f"/account?token={VALID_TOKEN}"))
        _assert_unauthorized(client.get(f"/account?access_token={VALID_TOKEN}"))
        _assert_unauthorized(
            client.get("/account", headers={"Cookie": f"token={VALID_TOKEN}; QMT_BRIDGE_TOKEN={VALID_TOKEN}"})
        )
        _assert_unauthorized(client.post("/account", json={"token": VALID_TOKEN}))
    assert host.calls == []


# 8. Cross-environment token -> 401.
def test_cross_environment_token_rejected():
    stg_app = create_app(Config(bridge_id="staging", port=8888, token=VALID_TOKEN), SpyHost())
    prd_app = create_app(Config(bridge_id="prd", port=8889, token=OTHER_TOKEN), SpyHost())
    with TestClient(stg_app) as stg_client, TestClient(prd_app) as prd_client:
        assert stg_client.get("/health", headers={"Authorization": f"Bearer {VALID_TOKEN}"}).status_code == 200
        _assert_unauthorized(prd_client.get("/health", headers={"Authorization": f"Bearer {VALID_TOKEN}"}))
        assert prd_client.get("/health", headers={"Authorization": f"Bearer {OTHER_TOKEN}"}).status_code == 200
        _assert_unauthorized(stg_client.get("/health", headers={"Authorization": f"Bearer {OTHER_TOKEN}"}))


# 9. Unauthenticated /health (and /capabilities) -> 401.
def test_unauthenticated_health_and_capabilities_return_401():
    host = SpyHost()
    with TestClient(create_app(Config(token=VALID_TOKEN), host)) as client:
        _assert_unauthorized(client.get("/health"))
        _assert_unauthorized(client.get("/capabilities"))
    assert host.calls == []


# 10. Unauthenticated POST /submit_order and POST /cancel_order -> 401 with zero business side effects.
def test_unauthenticated_order_commands_have_zero_side_effects(tmp_path):
    cfg = Config(bridge_id="test_auth_orders", account_id="66027616",
                 token=VALID_TOKEN, log_directory=str(tmp_path))
    host = BridgeHost(cfg)
    host.lifecycle = "RUNNING"
    order_calls = []
    host.order.handle = lambda method, params, verb: order_calls.append((method, params, verb))

    spy = SpyHost()
    for target_host in (host, spy):
        with TestClient(create_app(cfg, target_host)) as client:
            for endpoint in ("/submit_order", "/cancel_order"):
                r = client.post(endpoint, json={"client_order_id": "cid-1", "account_id": "66027616"})
                _assert_unauthorized(r)
    assert spy.calls == []
    assert order_calls == []
    assert host.command_slots._value == 128


# 11. Auth runs before body reading, JSON parsing, verb check, and routing.
def test_unauthenticated_bad_json_oversized_body_bad_verb_and_unknown_path_return_401():
    host = SpyHost()
    app = create_app(Config(token=VALID_TOKEN), host)
    with TestClient(app) as client:
        _assert_unauthorized(client.post("/account", content="{"))
        _assert_unauthorized(client.post("/account", content="x" * (1024 * 1024 + 100)))
        _assert_unauthorized(client.put("/account", content="{}"))
        _assert_unauthorized(client.delete("/account"))
        _assert_unauthorized(client.get("/no_such_route"))
    assert host.calls == []

    # Verify via raw ASGI that receive() is never called (no body buffering / reading).
    receive_called = False

    async def fail_receive():
        nonlocal receive_called
        receive_called = True
        return {"type": "http.request", "body": b"", "more_body": False}

    sent = _run_raw_asgi(
        app,
        {
            "type": "http",
            "method": "POST",
            "path": "/submit_order",
            "headers": [(b"content-length", b"104857600")],
        },
        receive=fail_receive,
    )
    assert sent[0]["status"] == 401
    assert receive_called is False
    assert host.calls == []

    head_sent = _run_raw_asgi(
        app,
        {
            "type": "http",
            "method": "HEAD",
            "path": "/health",
            "headers": [],
        },
        receive=fail_receive,
    )
    assert head_sent[0]["status"] == 401
    head_headers = dict(head_sent[0]["headers"])
    assert head_headers[b"www-authenticate"] == b"Bearer"
    assert head_headers[b"content-length"] == str(len(UNAUTHORIZED_BODY)).encode("ascii")
    assert head_sent[1]["body"] == b""
    assert receive_called is False
    assert host.calls == []


def test_non_http_lifespan_scope_passes_through_unchanged():
    seen = []

    async def inner(scope, receive, send):
        seen.append(scope["type"])

    middleware = BearerAuthMiddleware(inner, token=VALID_TOKEN)

    async def dummy_receive():
        return {"type": "lifespan.startup"}

    async def dummy_send(_msg):
        pass

    asyncio.run(middleware({"type": "lifespan"}, dummy_receive, dummy_send))
    assert seen == ["lifespan"]


# 12. Token rotation: new app instance accepts new token and rejects old token.
def test_token_rotation_between_instances():
    host1 = SpyHost()
    host2 = SpyHost()
    with TestClient(create_app(Config(token=VALID_TOKEN), host1)) as old_client:
        assert old_client.get("/health", headers={"Authorization": f"Bearer {VALID_TOKEN}"}).status_code == 200
    with TestClient(create_app(Config(token=OTHER_TOKEN), host2)) as new_client:
        _assert_unauthorized(new_client.get("/health", headers={"Authorization": f"Bearer {VALID_TOKEN}"}))
        assert new_client.get("/health", headers={"Authorization": f"Bearer {OTHER_TOKEN}"}).status_code == 200


# 13. Secret redaction across repr, health, startup logs, and auth failure logs.
def test_secret_redaction_in_config_health_and_logs(tmp_path):
    cfg = Config(bridge_id="test_redact", account_id="66027616",
                 token=VALID_TOKEN, log_directory=str(tmp_path))
    assert VALID_TOKEN not in repr(cfg)
    assert VALID_TOKEN[:12] not in repr(cfg)

    host = BridgeHost(cfg)
    captured = []
    host.logger = lambda level, message, **fields: captured.append((level, message, fields))
    host.logger.start = lambda: None
    host.logger.health = lambda: {"dropped": 0, "write_errors": 0}
    host.feed_link.start = lambda: None
    host.order_link.start = lambda: None
    host.order.start = lambda: None
    host.feed_link.stop = lambda: None
    host.order_link.stop = lambda: None
    host.order.stop = lambda: None
    host.order.runtime.stopped_event.set()
    host.logger.request_stop = lambda: None
    host.logger.join = lambda _t: True

    with TestClient(create_app(cfg, host)) as client:
        health_resp = client.get("/health", headers={"Authorization": f"Bearer {VALID_TOKEN}"})
        assert health_resp.status_code == 200
        assert VALID_TOKEN not in health_resp.text

        leaked_query_secret = "leaked-query-secret-value-999"
        wrong_attempt = "wrong-attempt-secret-0123456789abcdef"
        r = client.get(
            f"/account?token={leaked_query_secret}",
            headers={"Authorization": f"Bearer {wrong_attempt}"},
        )
        _assert_unauthorized(r)

    serialized = json.dumps(captured)
    assert VALID_TOKEN not in serialized
    assert VALID_TOKEN[:12] not in serialized
    assert wrong_attempt not in serialized
    assert wrong_attempt[:12] not in serialized
    assert leaked_query_secret not in serialized
    assert "Authorization" not in serialized

    auth_logs = [entry for entry in captured if entry[1] == "Authentication failed"]
    assert len(auth_logs) == 1
    level, message, fields = auth_logs[0]
    assert level == "WARNING"
    assert message == "Authentication failed"
    assert fields["path"] == "/account"
    assert fields["method"] == "GET"
    assert fields["status"] == 401
    assert fields["request_id"]
    assert "client_ip" in fields


# 14. Auth failure log rate limiting.
def test_auth_failure_log_rate_limiting_and_window_reset():
    host = SpyHost()
    now = [100.0]

    async def ok_app(scope, receive, send):
        await send({"type": "http.response.start", "status": 200, "headers": []})
        await send({"type": "http.response.body", "body": b"ok"})

    middleware = BearerAuthMiddleware(
        ok_app,
        token=VALID_TOKEN,
        host=host,
        log_burst=5,
        log_window_seconds=60.0,
        clock=lambda: now[0],
    )
    bad_scope = {
        "type": "http",
        "method": "GET",
        "path": "/account",
        "client": ("127.0.0.1", 50001),
        "headers": [(b"authorization", b"Bearer invalid")],
    }
    for _ in range(25):
        sent = _run_raw_asgi(middleware, bad_scope)
        assert sent[0]["status"] == 401
        assert sent[1]["body"] == UNAUTHORIZED_BODY

    assert len(host.logs) == 5
    assert all(level == "WARNING" and msg == "Authentication failed" for level, msg, _ in host.logs)

    # Advance past window; next failure logs suppressed count=20.
    now[0] += 61.0
    sent = _run_raw_asgi(middleware, bad_scope)
    assert sent[0]["status"] == 401
    assert len(host.logs) == 6
    assert host.logs[-1][2]["suppressed"] == 20


def test_default_app_burst_caps_flood_warning_logs():
    host = SpyHost()
    with TestClient(create_app(Config(token=VALID_TOKEN), host)) as client:
        for _ in range(50):
            _assert_unauthorized(client.get("/health"))
    auth_logs = [entry for entry in host.logs if entry[1] == "Authentication failed"]
    assert 1 <= len(auth_logs) <= 10
